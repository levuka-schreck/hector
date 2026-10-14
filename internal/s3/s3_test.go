package s3_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"hector/internal/datagen"
	"hector/internal/s3"
	"hector/internal/s3test"
)

// newClient wires a raw client to an in-process endpoint that checks every
// signature, so these tests exercise the real request path.
func newClient(t *testing.T, srv *s3test.Server, tune func(*s3.Config)) *s3.Raw {
	t.Helper()
	cfg := s3.Config{
		Endpoint: srv.URL, Bucket: srv.Bucket, Region: srv.Region,
		AccessKey: srv.AccessKey, SecretKey: srv.SecretKey, PathStyle: true,
	}
	if tune != nil {
		tune(&cfg)
	}
	c, err := s3.NewRaw(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func body(t *testing.T, size int64) s3.Body {
	t.Helper()
	g, err := datagen.New(datagen.Spec{Kind: datagen.Random}, 1<<20, 1<<20, 42, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	return func() io.ReadCloser { return datagen.NewReader(g, size) }
}

func TestFullObjectLifecycle(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	ctx := context.Background()

	if _, err := c.Probe(ctx); err != nil {
		t.Fatalf("probe: %v", err)
	}

	const size = 300 << 10
	put := c.Put(ctx, "obj/one", size, body(t, size), s3.Opts{})
	if put.Err != nil {
		t.Fatalf("put: %v", put.Err)
	}
	if put.Bytes != size {
		t.Errorf("put moved %d bytes, want %d", put.Bytes, size)
	}
	// An upload's payload moves during the write, and against a fast
	// endpoint the answer can begin before the write finishes, so a zero
	// TTFB is the honest reading rather than a missing measurement. What
	// must hold is that the round trip was timed and its parts add up.
	if put.Phases.TotalNs <= 0 || put.Phases.WriteNs <= 0 {
		t.Errorf("put phases not measured: %+v", put.Phases)
	}
	if sum := put.Phases.WriteNs + put.Phases.TTFBNs + put.Phases.BodyNs; sum > put.Phases.TotalNs {
		t.Errorf("put phases sum to %d, more than the %d the round trip took: %+v", sum, put.Phases.TotalNs, put.Phases)
	}

	get := c.Get(ctx, "obj/one")
	if get.Err != nil {
		t.Fatalf("get: %v", get.Err)
	}
	if get.Bytes != size {
		t.Errorf("get returned %d bytes, want %d", get.Bytes, size)
	}

	rng := c.GetRange(ctx, "obj/one", 1000, 4096)
	if rng.Err != nil {
		t.Fatalf("range get: %v", rng.Err)
	}
	if rng.Bytes != 4096 {
		t.Errorf("range get returned %d bytes, want 4096", rng.Bytes)
	}

	if h := c.Head(ctx, "obj/one"); h.Err != nil {
		t.Fatalf("head: %v", h.Err)
	}

	if cp := c.Copy(ctx, "obj/one", "obj/copy", s3.Opts{}); cp.Err != nil {
		t.Fatalf("copy: %v", cp.Err)
	}

	lst := c.List(ctx, "obj/", 100)
	if lst.Err != nil {
		t.Fatalf("list: %v", lst.Err)
	}
	if lst.Keys != 2 {
		t.Errorf("list found %d keys, want 2", lst.Keys)
	}

	for _, k := range []string{"obj/one", "obj/copy"} {
		if d := c.Delete(ctx, k); d.Err != nil {
			t.Fatalf("delete %s: %v", k, d.Err)
		}
	}
	if n := srv.ObjectCount(); n != 0 {
		t.Errorf("%d objects left after deleting them all", n)
	}
}

// A key with characters that need escaping must survive signing, the URL and
// the round trip. Getting this wrong shows up as SignatureDoesNotMatch in
// production and nowhere else.
func TestAwkwardKeysRoundTrip(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	ctx := context.Background()
	for _, key := range []string{
		"plain", "with space", "with+plus", "with~tilde", "nested/dir/obj",
		"percent%sign", "unicode-éè", "dots..and--dashes_x",
	} {
		const size = 8 << 10
		if r := c.Put(ctx, key, size, body(t, size), s3.Opts{}); r.Err != nil {
			t.Errorf("put %q: %v", key, r.Err)
			continue
		}
		g := c.Get(ctx, key)
		if g.Err != nil {
			t.Errorf("get %q: %v", key, g.Err)
			continue
		}
		if g.Bytes != size {
			t.Errorf("get %q returned %d bytes", key, g.Bytes)
		}
		if d := c.Delete(ctx, key); d.Err != nil {
			t.Errorf("delete %q: %v", key, d.Err)
		}
	}
}

func TestMultipartUpload(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	ctx := context.Background()

	const size = 26 << 20 // six parts at the 5 MiB floor
	const part = 5 << 20
	r := c.MultipartPut(ctx, "big/obj", size, part, 3, body(t, size), s3.Opts{})
	if r.Err != nil {
		t.Fatalf("multipart: %v", r.Err)
	}
	if r.Parts != 6 {
		t.Errorf("uploaded %d parts, want 6", r.Parts)
	}
	if r.Bytes != size {
		t.Errorf("multipart moved %d bytes, want %d", r.Bytes, size)
	}
	// create + 6 parts + complete
	if r.Requests != 8 {
		t.Errorf("multipart took %d requests, want 8", r.Requests)
	}
	if srv.PendingUploads() != 0 {
		t.Error("an upload was left pending, which would cost real money")
	}
	g := c.Head(ctx, "big/obj")
	if g.Err != nil {
		t.Fatalf("head after multipart: %v", g.Err)
	}
}

// A failed part must abort the upload rather than leave parts behind.
func TestMultipartAbortsOnFailure(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	srv.SetBehaviour(s3test.Behaviour{ErrorRate: 1}) // every part fails
	r := c.MultipartPut(context.Background(), "big/fail", 12<<20, 5<<20, 2, body(t, 12<<20), s3.Opts{})
	if r.Err == nil {
		t.Fatal("expected the upload to fail")
	}
	srv.SetBehaviour(s3test.Behaviour{})
	if n := srv.PendingUploads(); n != 0 {
		t.Errorf("%d uploads left pending after a failure", n)
	}
}

// Connection reuse is the thing most S3 clients get wrong, so hector has to
// be able to see it.
func TestConnectionReuseIsObserved(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	ctx := context.Background()

	keep := newClient(t, srv, nil)
	const size = 4 << 10
	keep.Put(ctx, "reuse", size, body(t, size), s3.Opts{})
	for i := 0; i < 10; i++ {
		if r := keep.Get(ctx, "reuse"); r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	st := keep.Stats()
	if st.ReuseRatio() < 0.8 {
		t.Errorf("reuse ratio %.2f with keep-alive on; the pool is not being used", st.ReuseRatio())
	}

	fresh := newClient(t, srv, func(c *s3.Config) { c.DisableKeepAlives = true })
	for i := 0; i < 6; i++ {
		fresh.Get(ctx, "reuse")
	}
	if st := fresh.Stats(); st.Reused != 0 {
		t.Errorf("keep-alive is off but %d requests reused a connection", st.Reused)
	}
}

// Throttling must be counted and surfaced, not hidden. This is what makes
// the difference between a benchmark and a profiler.
func TestThrottlingIsCountedNotHidden(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	srv.SetBehaviour(s3test.Behaviour{ThrottleOver: 1, Latency: 20 * time.Millisecond})
	c := newClient(t, srv, nil)
	ctx := context.Background()

	done := make(chan s3.OpResult, 8)
	for i := 0; i < 8; i++ {
		go func() { done <- c.Head(ctx, "nothing") }()
	}
	var throttled int
	for i := 0; i < 8; i++ {
		r := <-done
		if r.Throttled > 0 {
			throttled++
		}
	}
	if throttled == 0 {
		t.Fatal("concurrent requests against a throttling endpoint reported none")
	}
	if st := c.Stats(); st.Throttled == 0 {
		t.Error("client stats did not count the throttling")
	}
	var e *s3.Error
	r := c.Head(ctx, "nothing")
	if r.Err != nil && asErr(r.Err, &e) && e.Throttle() != (e.Status == 503) {
		t.Errorf("throttle classification wrong for status %d", e.Status)
	}
}

func asErr(err error, target **s3.Error) bool {
	e, ok := err.(*s3.Error)
	if ok {
		*target = e
	}
	return ok
}

// With retries off, an error is reported. With retries on, it is retried and
// counted. Both behaviours have to work, because the default is off on
// purpose and users will turn it on.
func TestRetryPolicy(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	srv.SetBehaviour(s3test.Behaviour{ErrorRate: 1})
	ctx := context.Background()

	once := newClient(t, srv, nil)
	r := once.Head(ctx, "k")
	if r.Err == nil {
		t.Fatal("expected a failure")
	}
	if r.Attempts != 1 {
		t.Errorf("made %d attempts with retries off", r.Attempts)
	}

	thrice := newClient(t, srv, func(c *s3.Config) {
		c.MaxAttempts = 3
		c.RetryBase = time.Millisecond
	})
	r = thrice.Head(ctx, "k")
	if r.Attempts != 3 {
		t.Errorf("made %d attempts, want 3", r.Attempts)
	}
	if st := thrice.Stats(); st.Retried != 2 {
		t.Errorf("counted %d retries, want 2", st.Retried)
	}
}

func TestMissingKeyIsNotFound(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	r := c.Get(context.Background(), "never/written")
	if r.Err == nil || !s3.IsNotFound(r.Err) {
		t.Errorf("want a not-found error, got %v", r.Err)
	}
}

func TestProbeExplainsAMissingBucket(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, func(c *s3.Config) { c.Bucket = "no-such-bucket" })
	_, err := c.Probe(context.Background())
	if err == nil {
		t.Fatal("probing a missing bucket should fail")
	}
	if !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("unhelpful probe error: %v", err)
	}
}

func TestProbeRejectsBadCredentials(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, func(c *s3.Config) { c.SecretKey = "wrong" })
	if _, err := c.Probe(context.Background()); err == nil {
		t.Fatal("probing with the wrong key should fail")
	}
}

// Injected first-byte delay has to show up as TTFB and not be smeared into
// the body time, or the central diagnostic is wrong.
func TestFirstByteDelayShowsUpAsTTFB(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	ctx := context.Background()
	const size = 64 << 10
	c.Put(ctx, "slow", size, body(t, size), s3.Opts{})

	fast := c.Get(ctx, "slow")
	srv.SetBehaviour(s3test.Behaviour{FirstByteDelay: 60 * time.Millisecond})
	slow := c.Get(ctx, "slow")
	if slow.Err != nil || fast.Err != nil {
		t.Fatalf("get failed: %v %v", fast.Err, slow.Err)
	}
	delta := slow.Phases.TTFBNs - fast.Phases.TTFBNs
	if delta < int64(40*time.Millisecond) {
		t.Errorf("a 60ms first-byte delay moved TTFB by only %v", time.Duration(delta))
	}
	if slow.Phases.BodyNs > int64(40*time.Millisecond) {
		t.Errorf("the delay leaked into body time: %v", time.Duration(slow.Phases.BodyNs))
	}
}
