package s3

import (
	"crypto/tls"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"
)

// tracer captures one request's phases. It is created per request because
// httptrace hooks close over it; the allocation is small next to an HTTP
// round trip and is what buys the breakdown.
//
// The mutex is not optional. http.Transport may start a connection on a
// goroutine that outlives the request that triggered it -- speculative
// dials, and requests that end up served by an idle connection instead --
// so ConnectDone and TLSHandshakeDone can fire while the requesting
// goroutine is already reading the result. Without the lock the phase
// numbers race, which is both a data race and, quietly, wrong arithmetic.
type tracer struct {
	mu sync.Mutex
	p  Phases

	start                                  time.Time
	dnsAt, connAt, tlsAt, gotConn, wroteAt time.Time
	firstByte, bodyFrom                    time.Time
	tlsState                               *tls.ConnectionState
}

func newTracer() *tracer { return &tracer{start: time.Now()} }

// trace returns the hooks to attach to a request's context.
func (t *tracer) trace() *httptrace.ClientTrace {
	set := func(f func()) {
		t.mu.Lock()
		f()
		t.mu.Unlock()
	}
	return &httptrace.ClientTrace{
		DNSStart: func(httptrace.DNSStartInfo) { set(func() { t.dnsAt = time.Now() }) },
		DNSDone: func(httptrace.DNSDoneInfo) {
			set(func() {
				if !t.dnsAt.IsZero() {
					t.p.DNSNs = time.Since(t.dnsAt).Nanoseconds()
				}
			})
		},
		ConnectStart: func(_, _ string) { set(func() { t.connAt = time.Now() }) },
		ConnectDone: func(_, _ string, err error) {
			set(func() {
				if err == nil && !t.connAt.IsZero() {
					t.p.ConnectNs = time.Since(t.connAt).Nanoseconds()
				}
			})
		},
		TLSHandshakeStart: func() { set(func() { t.tlsAt = time.Now() }) },
		TLSHandshakeDone: func(cs tls.ConnectionState, err error) {
			set(func() {
				if err == nil && !t.tlsAt.IsZero() {
					t.p.TLSNs = time.Since(t.tlsAt).Nanoseconds()
					t.tlsState = &cs
				}
			})
		},
		GotConn: func(i httptrace.GotConnInfo) {
			set(func() {
				t.gotConn = time.Now()
				t.p.Reused, t.p.WasIdle = i.Reused, i.WasIdle
				t.p.IdleNs = i.IdleTime.Nanoseconds()
				if !i.Reused {
					t.p.NewConns = 1
				}
			})
		},
		WroteRequest:         func(httptrace.WroteRequestInfo) { set(func() { t.wroteAt = time.Now() }) },
		GotFirstResponseByte: func() { set(func() { t.firstByte = time.Now() }) },
	}
}

// attach wires the tracer into a request.
func (t *tracer) attach(req *http.Request) *http.Request {
	return req.WithContext(httptrace.WithClientTrace(req.Context(), t.trace()))
}

// headersDone records the phases known once the response header is in hand.
// Body time is still running at this point.
//
// Sending and receiving are not guaranteed to be in that order. net/http
// writes a request on one goroutine and reads the response on another, so an
// endpoint that starts answering before the last of an upload has been
// flushed -- anything fast, and anything on a loopback -- can have its first
// byte observed before the write-completion callback runs. Subtracting one
// from the other then yields a negative "time spent waiting", which makes
// every share in the report nonsense. When the two overlap there was no
// measurable wait, and the read is what continues from the write.
func (t *tracer) headersDone() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.wroteAt.IsZero() && !t.gotConn.IsZero() {
		t.p.WriteNs = t.wroteAt.Sub(t.gotConn).Nanoseconds()
	}
	if t.firstByte.IsZero() {
		return
	}
	t.bodyFrom = t.firstByte
	switch {
	case t.wroteAt.IsZero():
		t.p.TTFBNs = t.firstByte.Sub(t.start).Nanoseconds()
	case t.firstByte.After(t.wroteAt):
		t.p.TTFBNs = t.firstByte.Sub(t.wroteAt).Nanoseconds()
	default:
		t.p.TTFBNs = 0
		t.bodyFrom = t.wroteAt
	}
	if t.p.TTFBNs < 0 {
		t.p.TTFBNs = 0
	}
}

// done closes out the measurement after the body has been read. The phases
// partition the round trip, so body runs from wherever TTFB left off.
func (t *tracer) done() Phases {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.bodyFrom.IsZero() {
		t.p.BodyNs = time.Since(t.bodyFrom).Nanoseconds()
	} else if !t.firstByte.IsZero() {
		t.p.BodyNs = time.Since(t.firstByte).Nanoseconds()
	}
	t.p.TotalNs = time.Since(t.start).Nanoseconds()
	return t.p
}

// counters are the pool facts a client accumulates. Kept atomic because
// every worker shares one client, which is the point: they share its pool.
type counters struct {
	requests, reused, newConns, throttled, retried, failed atomic.Int64
}

func (c *counters) observe(p Phases) {
	c.requests.Add(1)
	if p.Reused {
		c.reused.Add(1)
	} else {
		c.newConns.Add(1)
	}
}

func (c *counters) snapshot() PoolStats {
	return PoolStats{
		Requests: c.requests.Load(), Reused: c.reused.Load(), NewConns: c.newConns.Load(),
		Throttled: c.throttled.Load(), Retried: c.retried.Load(), Failed: c.failed.Load(),
	}
}

// tlsInfo returns the handshake state, if there was one.
func (t *tracer) tlsInfo() *tls.ConnectionState {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tlsState
}
