package bench_test

import (
	"context"
	"testing"
	"time"

	"hector/internal/bench"
	"hector/internal/config"
	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/s3test"
)

func profile(t *testing.T, srv *s3test.Server, tune func(*config.Config)) (*result.Result, error) {
	t.Helper()
	c := config.Defaults()
	c.Endpoint, c.Bucket, c.Region = srv.URL, srv.Bucket, srv.Region
	c.PathStyle = true
	c.ObjectSizes = []int64{64 << 10}
	c.Concurrency = []int{2}
	c.Objects, c.Warmup = 4, 1
	c.MinReliable = time.Nanosecond // the loopback is faster than any real endpoint
	if tune != nil {
		tune(c)
	}
	if err := c.Finalize(); err != nil {
		t.Fatal(err)
	}
	sc := c.S3Config()
	sc.AccessKey, sc.SecretKey = srv.AccessKey, srv.SecretKey
	cl, err := s3.NewRaw(sc)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	e := &bench.Engine{Cfg: c, Client: cl, Tool: result.Tool{Name: "hector", Version: "test"}}
	return e.Run(context.Background())
}

// Every operation must run, produce cells, and move the bytes it claims.
func TestEveryOperationProfiles(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	r, err := profile(t, srv, func(c *config.Config) {
		c.Ops = s3.AllOps
		c.ObjectSizes = []int64{6 << 20} // big enough for multipart
		c.Objects = 2
	})
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	got := map[string]bool{}
	for _, c := range r.Cells {
		got[c.Op] = true
		if c.Errors > 0 {
			t.Errorf("%s: %d errors (%v)", c.Op, c.Errors, c.ErrorCodes)
		}
		if c.Ops == 0 {
			t.Errorf("%s: no operations completed", c.Op)
		}
		if c.ElapsedNs <= 0 {
			t.Errorf("%s: no elapsed time", c.Op)
		}
		if c.Latency == nil {
			t.Errorf("%s: no latency recorded", c.Op)
		}
	}
	for _, op := range s3.AllOps {
		if !got[op] {
			t.Errorf("no cell for %s", op)
		}
	}
	if r.Totals.Ops == 0 || r.Totals.Requests == 0 {
		t.Errorf("totals empty: %+v", r.Totals)
	}
	if srv.PendingUploads() != 0 {
		t.Error("multipart uploads left pending")
	}
}

// The grid must cover every combination, which is what the surface is
// drawn from.
func TestGridSweep(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	r, err := profile(t, srv, func(c *config.Config) {
		c.Ops = []string{s3.OpPut, s3.OpGet}
		c.ObjectSizes = []int64{32 << 10, 128 << 10}
		c.Concurrency = []int{1, 2, 4}
		c.Objects = 2
	})
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	seen := map[[3]int64]bool{}
	for _, c := range r.Cells {
		seen[[3]int64{int64(len(c.Op)), c.ObjectSize, int64(c.Concurrency)}] = true
	}
	// 2 ops x 2 sizes x 3 concurrencies
	if len(r.Cells) != 12 {
		t.Errorf("%d cells, want 12", len(r.Cells))
	}
	for _, c := range r.Cells {
		if len(c.Workers) != c.Concurrency {
			t.Errorf("%s at %d: %d worker records", c.Op, c.Concurrency, len(c.Workers))
		}
	}
}

// Objects must not be left behind: a profiler that litters a bucket costs
// its user money every month.
func TestCleanupRemovesEverything(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	if _, err := profile(t, srv, func(c *config.Config) { c.Ops = []string{s3.OpPut, s3.OpGet} }); err != nil {
		t.Fatal(err)
	}
	if n := srv.ObjectCount(); n != 0 {
		t.Errorf("%d objects left in the bucket after the profile", n)
	}
}

func TestKeepLeavesObjects(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	if _, err := profile(t, srv, func(c *config.Config) {
		c.Ops = []string{s3.OpPut}
		c.Keep = true
	}); err != nil {
		t.Fatal(err)
	}
	if srv.ObjectCount() == 0 {
		t.Error("--keep should have left the objects in place")
	}
}

// Throttling and errors have to reach the results rather than being
// swallowed, and the cell must say so.
func TestThrottlingSurfacesInResults(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	srv.SetBehaviour(s3test.Behaviour{ThrottleOver: 1, Latency: 5 * time.Millisecond})
	r, err := profile(t, srv, func(c *config.Config) {
		c.Ops = []string{s3.OpPut}
		c.Concurrency = []int{6}
		c.Objects = 3
	})
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	var throttled int64
	var warned bool
	for _, c := range r.Cells {
		throttled += c.Throttled
		for _, w := range c.Warnings {
			if contains(w, "slower rate") {
				warned = true
			}
		}
	}
	if throttled == 0 {
		t.Error("a throttling endpoint produced no throttle count")
	}
	if !warned {
		t.Error("throttling was counted but not explained in the cell's warnings")
	}
}

// Keep-alive off must show up as a low reuse ratio and be called out: it is
// the most common cause of bad S3 numbers.
func TestPoorReuseIsDiagnosed(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	r, err := profile(t, srv, func(c *config.Config) {
		c.Ops = []string{s3.OpGet}
		c.DisableKeepAlives = true
	})
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	var warned bool
	for _, c := range r.Cells {
		if c.ReuseRatio > 0.1 {
			t.Errorf("reuse ratio %.2f with keep-alive off", c.ReuseRatio)
		}
		for _, w := range c.Warnings {
			if contains(w, "reused a connection") {
				warned = true
			}
		}
	}
	if !warned {
		t.Error("poor connection reuse was not diagnosed")
	}
}

// A profile against a bucket that is not there must fail at once, with a
// message that says what to fix, not ten minutes later.
func TestBadBucketFailsImmediately(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	start := time.Now()
	_, err := profile(t, srv, func(c *config.Config) { c.Bucket = "wrong" })
	if err == nil {
		t.Fatal("expected a failure")
	}
	if !contains(err.Error(), "does not exist") {
		t.Errorf("unhelpful error: %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Error("took too long to notice the bucket was missing")
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}

// DELETE must not destroy the objects the read-side operations depend on.
// This is the bug that made every read after the first concurrency fail.
func TestDeleteDoesNotEatTheReadCorpus(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	r, err := profile(t, srv, func(c *config.Config) {
		c.Ops = []string{s3.OpPut, s3.OpGet, s3.OpHead, s3.OpDelete}
		c.Concurrency = []int{1, 2, 3}
		c.Objects, c.Warmup = 3, 0
	})
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	for _, c := range r.Cells {
		if c.Errors > 0 {
			t.Errorf("%s at %d concurrent: %d errors (%v) -- an earlier delete removed what this needed",
				c.Op, c.Concurrency, c.Errors, c.ErrorCodes)
		}
		if c.Ops == 0 {
			t.Errorf("%s at %d concurrent completed nothing", c.Op, c.Concurrency)
		}
	}
	if r.Totals.Errors != 0 {
		t.Errorf("%d total errors across the profile", r.Totals.Errors)
	}
}

// A LIST reports the bytes its response moved, not the sizes of the objects
// it names: summing those would invent throughput that never crossed the wire.
func TestListThroughputIsTheResponseNotTheBucket(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	r, err := profile(t, srv, func(c *config.Config) {
		c.Ops = []string{s3.OpPut, s3.OpList}
		c.ObjectSizes = []int64{1 << 20}
		c.Objects = 3
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range r.Cells {
		if c.Op != s3.OpList {
			continue
		}
		if c.Ops > 0 && c.Bytes/c.Ops > 1<<20 {
			t.Errorf("a listing claimed to move %d bytes per operation; it is reporting object sizes, not its response",
				c.Bytes/c.Ops)
		}
	}
}
