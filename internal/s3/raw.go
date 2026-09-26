package s3

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"hector/internal/sigv4"
)

// Raw speaks HTTP to the endpoint directly. Nothing sits between the
// measurement and the wire, so the phases mean what they say and the retry
// policy is the one the profile asked for.
type Raw struct {
	cfg    Config
	base   *url.URL
	signer *sigv4.Signer
	creds  sigv4.Credentials
	hc     *http.Client
	cnt    counters

	once sync.Once
	info EndpointInfo
}

// NewRaw builds the dependency-free backend.
func NewRaw(cfg Config) (*Raw, error) {
	cfg = cfg.WithDefaults()
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("no endpoint")
	}
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("no bucket")
	}
	ep := cfg.Endpoint
	if !strings.Contains(ep, "://") {
		ep = "https://" + ep
	}
	u, err := url.Parse(ep)
	if err != nil {
		return nil, fmt.Errorf("endpoint %q: %w", cfg.Endpoint, err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("endpoint %q has no host", cfg.Endpoint)
	}
	u.Path = strings.TrimSuffix(u.Path, "/")

	tr := newTransport(cfg)
	return &Raw{
		cfg: cfg, base: u,
		signer: sigv4.New(cfg.Region),
		creds:  sigv4.Credentials{AccessKey: cfg.AccessKey, SecretKey: cfg.SecretKey, SessionToken: cfg.Session},
		hc:     &http.Client{Transport: tr, Timeout: cfg.RequestTimeout},
	}, nil
}

func (r *Raw) Name() string { return "raw" }

func (r *Raw) Describe() string {
	parts := []string{"direct HTTP"}
	if r.cfg.PathStyle {
		parts = append(parts, "path-style")
	} else {
		parts = append(parts, "virtual-host style")
	}
	parts = append(parts, fmt.Sprintf("%d idle conns/host", r.cfg.MaxIdleConnsPerHost))
	if r.cfg.DisableKeepAlives {
		parts = append(parts, "keep-alive off")
	}
	if r.cfg.MaxAttempts > 1 {
		parts = append(parts, fmt.Sprintf("up to %d attempts", r.cfg.MaxAttempts))
	} else {
		parts = append(parts, "no retries")
	}
	if r.cfg.SignPayload {
		parts = append(parts, "signed payloads")
	}
	return strings.Join(parts, ", ")
}

func (r *Raw) Stats() PoolStats { return r.cnt.snapshot() }

func (r *Raw) Close() { r.hc.CloseIdleConnections() }

// urlFor builds the request URL for a key, honouring the addressing style.
func (r *Raw) urlFor(key string, query url.Values) string {
	var b strings.Builder
	b.WriteString(r.base.Scheme)
	b.WriteString("://")
	if r.cfg.PathStyle {
		b.WriteString(r.base.Host)
		b.WriteString(r.base.Path)
		b.WriteByte('/')
		b.WriteString(r.cfg.Bucket)
	} else {
		b.WriteString(r.cfg.Bucket)
		b.WriteByte('.')
		b.WriteString(r.base.Host)
		b.WriteString(r.base.Path)
	}
	b.WriteByte('/')
	if key != "" {
		b.WriteString(sigv4.EncodeKey(r.key(key)))
	}
	if len(query) > 0 {
		b.WriteByte('?')
		b.WriteString(encodeQuery(query))
	}
	return b.String()
}

// key applies the configured prefix.
func (r *Raw) key(k string) string {
	if r.cfg.Prefix == "" {
		return k
	}
	return strings.TrimSuffix(r.cfg.Prefix, "/") + "/" + k
}

// encodeQuery sorts and encodes deterministically so the signature and the
// sent URL always agree.
func encodeQuery(q url.Values) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		for _, v := range q[k] {
			if b.Len() > 0 {
				b.WriteByte('&')
			}
			b.WriteString(url.QueryEscape(k))
			b.WriteByte('=')
			b.WriteString(url.QueryEscape(v))
		}
	}
	return b.String()
}

// request is one signed round trip with phases captured.
type request struct {
	method   string
	key      string
	query    url.Values
	headers  map[string]string
	body     Body
	size     int64
	wantBody bool // read and count the response body
	discard  bool // read the body but do not count it (errors, listings)
}

// roundTrip performs one attempt. The response body is always drained so the
// connection returns to the pool; a body left unread is a connection lost,
// which would quietly destroy the reuse ratio the profile is measuring.
// roundTripResult is one attempt's outcome.
type roundTripResult struct {
	bytes  int64
	status int
	phases Phases
	body   []byte
	etag   string
}

func (r *Raw) roundTrip(ctx context.Context, rq request) (roundTripResult, error) {
	u := r.urlFor(rq.key, rq.query)
	var rdr io.ReadCloser
	if rq.body != nil {
		rdr = rq.body()
	}
	req, err := http.NewRequestWithContext(ctx, rq.method, u, rdr)
	if err != nil {
		return roundTripResult{}, err
	}
	if rq.body != nil {
		req.ContentLength = rq.size
		b := rq.body
		req.GetBody = func() (io.ReadCloser, error) { return b(), nil }
	}
	req.Header.Set("User-Agent", r.cfg.UserAgent)
	for k, v := range rq.headers {
		req.Header.Set(k, v)
	}

	payloadHash := sigv4.UnsignedPayload
	if rq.body == nil {
		payloadHash = sigv4.EmptyPayload
	} else if r.cfg.SignPayload {
		buf, err := io.ReadAll(rq.body())
		if err != nil {
			return roundTripResult{}, err
		}
		payloadHash = sigv4.SHA256Hex(buf)
	}
	r.signer.Sign(req, r.creds, payloadHash, time.Now())

	t := newTracer()
	resp, err := r.hc.Do(t.attach(req))
	if err != nil {
		p := t.done()
		r.cnt.observe(p)
		r.cnt.failed.Add(1)
		return roundTripResult{phases: p}, err
	}
	t.headersDone()
	defer resp.Body.Close()

	var n int64
	var raw []byte
	etag := resp.Header.Get("ETag")
	switch {
	case resp.StatusCode >= 300 || rq.discard:
		// Error bodies are small; keep them, they carry the S3 error code.
		raw, _ = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		io.Copy(io.Discard, resp.Body)
	case rq.wantBody:
		n, err = io.Copy(io.Discard, resp.Body)
	default:
		io.Copy(io.Discard, resp.Body)
	}
	p := t.done()
	r.cnt.observe(p)
	if err != nil {
		r.cnt.failed.Add(1)
		return roundTripResult{n, resp.StatusCode, p, raw, etag}, err
	}
	if resp.StatusCode >= 300 {
		e := parseError(resp, raw)
		e.Op, e.Key = rq.method, rq.key
		if e.Throttle() {
			r.cnt.throttled.Add(1)
		} else {
			r.cnt.failed.Add(1)
		}
		return roundTripResult{n, resp.StatusCode, p, raw, etag}, e
	}
	return roundTripResult{n, resp.StatusCode, p, raw, etag}, nil
}

// do runs a request with the configured retry policy, accumulating phases
// across attempts so a retried operation reports what it really cost.
func (r *Raw) do(ctx context.Context, op string, rq request) OpResult {
	res := OpResult{Op: op, Key: rq.key}
	for attempt := 1; attempt <= max(1, r.cfg.MaxAttempts); attempt++ {
		rt, err := r.roundTrip(ctx, rq)
		res.Attempts = attempt
		res.Requests++
		res.Status = rt.status
		res.Phases.Add(rt.phases)
		res.Bytes += rt.bytes
		if err == nil {
			res.Err = nil
			res.rawBody, res.etag = rt.body, rt.etag
			return res
		}
		res.Err = err
		if e, ok := err.(*Error); ok && e.Throttle() {
			res.Throttled++
		}
		if attempt == r.cfg.MaxAttempts || !retryable(err) || ctx.Err() != nil {
			return res
		}
		r.cnt.retried.Add(1)
		res.Bytes = 0 // a retried transfer starts over
		select {
		case <-time.After(backoff(r.cfg.RetryBase, r.cfg.RetryMax, attempt)):
		case <-ctx.Done():
			return res
		}
	}
	return res
}

func retryable(err error) bool {
	if e, ok := err.(*Error); ok {
		return e.Retryable()
	}
	return true // transport errors: a connection reset can be transient
}

// backoff is exponential with the attempt number, capped.
func backoff(base, cap time.Duration, attempt int) time.Duration {
	d := base << uint(attempt-1)
	if d > cap || d <= 0 {
		d = cap
	}
	return d
}

func parseError(resp *http.Response, body []byte) *Error {
	e := &Error{Status: resp.StatusCode, RequestID: resp.Header.Get("x-amz-request-id")}
	if len(body) > 0 {
		var x struct {
			XMLName   xml.Name `xml:"Error"`
			Code      string   `xml:"Code"`
			Message   string   `xml:"Message"`
			RequestID string   `xml:"RequestId"`
		}
		if err := xml.Unmarshal(body, &x); err == nil {
			e.Code, e.Message = x.Code, x.Message
			if e.RequestID == "" {
				e.RequestID = x.RequestID
			}
		}
	}
	if e.Code == "" {
		e.Code = http.StatusText(resp.StatusCode)
	}
	return e
}
