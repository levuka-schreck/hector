//go:build sdk

package s3_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"hector/internal/s3"
	"hector/internal/s3test"
)

// The SDK backend exists so a profile can measure what an application built
// on the SDK would see. These tests check it against the same signature-
// verifying endpoint the raw client is tested against: the point is that the
// two backends agree about what happened, so a report does not have to know
// which one ran.

func newSDK(t *testing.T, srv *s3test.Server, tune func(*s3.Config)) *s3.SDK {
	t.Helper()
	cfg := s3.Config{
		Endpoint: srv.URL, Bucket: srv.Bucket, Region: srv.Region,
		AccessKey: srv.AccessKey, SecretKey: srv.SecretKey, PathStyle: true,
	}
	if tune != nil {
		tune(&cfg)
	}
	c, err := s3.NewSDK(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestSDKFullObjectLifecycle(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newSDK(t, srv, nil)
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
	if put.Phases.TotalNs <= 0 {
		t.Errorf("put was not timed: %+v", put.Phases)
	}

	get := c.Get(ctx, "obj/one")
	if get.Err != nil {
		t.Fatalf("get: %v", get.Err)
	}
	if get.Bytes != size {
		t.Errorf("get returned %d bytes, want %d", get.Bytes, size)
	}
	// The SDK owns the HTTP client, so the phases are thinner here -- but
	// the split the profile actually reports on, waiting versus reading,
	// must still be real.
	if get.Phases.TTFBNs <= 0 || get.Phases.BodyNs <= 0 {
		t.Errorf("get should separate waiting from reading: %+v", get.Phases)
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

// Keys that need escaping are where a signer and an SDK most often disagree.
func TestSDKAwkwardKeysRoundTrip(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newSDK(t, srv, nil)
	ctx := context.Background()

	keys := []string{
		"plain",
		"with space",
		"with+plus",
		"nested/deep/path/obj",
		"unicode-ü-é",
		"punct!-_.*'()",
		"percent%20already",
	}
	const size = 4096
	for _, k := range keys {
		if put := c.Put(ctx, k, size, body(t, size), s3.Opts{}); put.Err != nil {
			t.Fatalf("put %q: %v", k, put.Err)
		}
		if get := c.Get(ctx, k); get.Err != nil {
			t.Fatalf("get %q: %v", k, get.Err)
		} else if get.Bytes != size {
			t.Errorf("get %q returned %d bytes, want %d", k, get.Bytes, size)
		}
		if d := c.Delete(ctx, k); d.Err != nil {
			t.Fatalf("delete %q: %v", k, d.Err)
		}
	}
}

func TestSDKMultipartUpload(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newSDK(t, srv, nil)
	ctx := context.Background()

	const size = 18 << 20
	const part = 5 << 20
	res := c.MultipartPut(ctx, "big", size, part, 3, body(t, size), s3.Opts{})
	if res.Err != nil {
		t.Fatalf("multipart put: %v", res.Err)
	}
	if res.Bytes != size {
		t.Errorf("multipart moved %d bytes, want %d", res.Bytes, size)
	}
	if res.Parts != 4 {
		t.Errorf("multipart used %d parts, want 4", res.Parts)
	}
	if get := c.Get(ctx, "big"); get.Err != nil {
		t.Fatalf("get after multipart: %v", get.Err)
	} else if get.Bytes != size {
		t.Errorf("assembled object is %d bytes, want %d", get.Bytes, size)
	}
	if n := srv.PendingUploads(); n != 0 {
		t.Errorf("%d multipart uploads left pending", n)
	}
	if d := c.Delete(ctx, "big"); d.Err != nil {
		t.Fatal(d.Err)
	}
}

// An SDK error has to arrive as hector's own *s3.Error, or every finding and
// every report line that reads a code would go blank on the SDK backend.
func TestSDKErrorsTranslate(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newSDK(t, srv, nil)

	res := c.Get(context.Background(), "nothing-here")
	if res.Err == nil {
		t.Fatal("getting a missing key should fail")
	}
	var e *s3.Error
	if !errors.As(res.Err, &e) {
		t.Fatalf("want an *s3.Error, got %T: %v", res.Err, res.Err)
	}
	if e.Status != 404 {
		t.Errorf("status %d, want 404", e.Status)
	}
	if e.Code != "NoSuchKey" {
		t.Errorf("code %q, want NoSuchKey", e.Code)
	}
}

// Throttling is the thing a profile most wants to see, so it must be counted
// rather than retried away or reported as a plain failure.
func TestSDKThrottlingIsCounted(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	srv.SetBehaviour(s3test.Behaviour{ThrottleOver: 1, Latency: 20 * time.Millisecond})
	c := newSDK(t, srv, nil)
	ctx := context.Background()

	done := make(chan s3.OpResult, 8)
	for i := 0; i < 8; i++ {
		go func() { done <- c.Head(ctx, "nothing") }()
	}
	throttled := 0
	for i := 0; i < 8; i++ {
		throttled += (<-done).Throttled
	}
	if throttled == 0 {
		t.Fatal("the endpoint asked for a slower rate and nothing counted it")
	}
	if st := c.Stats(); st.Throttled == 0 {
		t.Error("pool stats did not record any throttling")
	}
}

// Both backends share one transport builder, so the SDK must keep connections
// alive exactly as the raw client does. If it did not, a comparison between
// them would be measuring two different pools.
func TestSDKReusesConnections(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newSDK(t, srv, nil)
	ctx := context.Background()

	for i := 0; i < 12; i++ {
		if res := c.Head(ctx, "absent"); res.Err == nil {
			t.Fatal("head of a missing key should fail")
		}
	}
	st := c.Stats()
	if st.Requests < 12 {
		t.Fatalf("only %d requests recorded, want at least 12", st.Requests)
	}
	if got := float64(st.Reused) / float64(st.Requests); got < 0.5 {
		t.Errorf("reuse ratio %.0f%%, want most requests on a kept connection", got*100)
	}
}
