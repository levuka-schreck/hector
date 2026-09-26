//go:build sdk

package s3

import (
	"context"
	"io"
	"net/http"
	"sync"
)

// The SDK owns request construction, retry and marshalling; it does not own
// the connection. hector hands it an http.Client of hector's own making, so
// the pool facts -- was the connection reused, how long did DNS, connect and
// TLS take, when did the first response byte arrive -- are hector's to
// measure, and measuring them is not peering into the SDK's internals.
//
// What stays out of reach here is the boundary between one API call and its
// HTTP requests: the SDK may retry, and a call's total time includes its own
// marshalling. That difference is kept rather than hidden: an operation's
// TotalNs is the whole API call, while the phases below sum only the time on
// the wire.

// opTrace collects the HTTP facts of one logical operation. An operation can
// be several round trips -- the SDK retries, and a multipart upload is many
// requests -- so everything accumulates and the struct is concurrency-safe.
type opTrace struct {
	mu       sync.Mutex
	phases   Phases
	requests int
	respBody int64 // response bytes actually read off the wire
}

func (o *opTrace) addRequest(p Phases, n int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	total := o.phases.TotalNs
	o.phases.Add(p)
	o.phases.TotalNs = total // the caller owns the total; phases are wire time
	o.requests++
	o.respBody += n
}

// wire returns the accumulated phases, request count and response bytes.
func (o *opTrace) wire() (Phases, int, int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.phases, o.requests, o.respBody
}

type opTraceKey struct{}

func withOpTrace(ctx context.Context, o *opTrace) context.Context {
	return context.WithValue(ctx, opTraceKey{}, o)
}

func opTraceFrom(ctx context.Context) *opTrace {
	o, _ := ctx.Value(opTraceKey{}).(*opTrace)
	return o
}

// traceRT times every round trip the SDK makes and folds the result into the
// operation in flight.
type traceRT struct {
	base http.RoundTripper
	cnt  *counters
}

func (rt *traceRT) RoundTrip(req *http.Request) (*http.Response, error) {
	o := opTraceFrom(req.Context())
	if o == nil {
		return rt.base.RoundTrip(req)
	}
	tr := newTracer()
	resp, err := rt.base.RoundTrip(tr.attach(req))
	if err != nil {
		p := tr.done()
		rt.cnt.observe(p)
		o.addRequest(p, 0)
		return nil, err
	}
	tr.headersDone()
	resp.Body = &tracedBody{rc: resp.Body, tr: tr, o: o, cnt: rt.cnt}
	return resp, nil
}

// tracedBody closes out the measurement when the response body is finished
// with, which is the only moment the read time is actually known. Recording
// is guarded by a sync.Once because a body can be both drained to EOF and
// then closed, and either may come first.
type tracedBody struct {
	rc  io.ReadCloser
	tr  *tracer
	o   *opTrace
	cnt *counters

	once sync.Once
	n    int64
}

func (b *tracedBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	b.n += int64(n)
	if err != nil {
		b.record()
	}
	return n, err
}

func (b *tracedBody) Close() error {
	err := b.rc.Close()
	b.record()
	return err
}

func (b *tracedBody) record() {
	b.once.Do(func() {
		p := b.tr.done()
		// A response nobody read has no read time. Without this an upload
		// -- whose response is empty, and which the SDK closes only after
		// its own deserialization has run -- would report most of its
		// operation as "reading the body". Zeroing it hands that time to
		// the client phase instead, which is where it actually went.
		if b.n == 0 {
			p.BodyNs = 0
		}
		b.cnt.observe(p)
		b.o.addRequest(p, b.n)
	})
}

// partSeeker is a seekable window onto an object's content. The SDK rewinds
// a body to hash it and rewinds again to send it, so a part has to be
// seekable in its own right rather than merely readable once -- which only
// matters under --sign-payload, and fails confusingly when it is missing.
type partSeeker struct {
	rs  io.ReadSeeker
	c   io.Closer
	off int64 // where this part begins in the object
	n   int64 // its length
	pos int64 // 0..n
}

func (p *partSeeker) Read(b []byte) (int, error) {
	if p.pos >= p.n {
		return 0, io.EOF
	}
	if int64(len(b)) > p.n-p.pos {
		b = b[:p.n-p.pos]
	}
	n, err := p.rs.Read(b)
	p.pos += int64(n)
	return n, err
}

func (p *partSeeker) Seek(off int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = off
	case io.SeekCurrent:
		abs = p.pos + off
	case io.SeekEnd:
		abs = p.n + off
	}
	if abs < 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if _, err := p.rs.Seek(p.off+abs, io.SeekStart); err != nil {
		return 0, err
	}
	p.pos = abs
	return abs, nil
}

func (p *partSeeker) Close() error {
	if p.c != nil {
		return p.c.Close()
	}
	return nil
}

// partReader returns one part's bytes, seekable when the source allows it.
func partReader(body Body, off, n int64) io.Reader {
	rc := body()
	if rs, ok := rc.(io.ReadSeeker); ok {
		p := &partSeeker{rs: rs, c: rc, off: off, n: n}
		if _, err := p.Seek(0, io.SeekStart); err == nil {
			return p
		}
	}
	if off > 0 {
		io.CopyN(io.Discard, rc, off)
	}
	return io.LimitReader(rc, n)
}
