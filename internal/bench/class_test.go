package bench_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"hector/internal/bench"
	"hector/internal/config"
	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/s3test"
)

// The trap in sweeping storage classes is silent: if two tiers share an
// object, the GET cell for one of them reads the other's object and reports
// a number for a tier it never touched. Nothing in the output would say so,
// which is why it is worth a test of its own.

func classRun(t *testing.T, srv *s3test.Server, classes []string, ops []string) *result.Result {
	t.Helper()
	cfg := config.Defaults()
	cfg.Endpoint, cfg.Bucket, cfg.Region = srv.URL, srv.Bucket, srv.Region
	cfg.PathStyle = true
	cfg.Ops = ops
	cfg.ObjectSizes = []int64{64 << 10}
	cfg.Concurrency = []int{2}
	cfg.Objects = 2
	cfg.Warmup = 0
	cfg.MinReliable = time.Microsecond
	cfg.StorageClasses = classes
	cfg.Keep = true // leave the objects so their classes can be inspected
	if err := cfg.Finalize(); err != nil {
		t.Fatal(err)
	}
	sc := cfg.S3Config()
	sc.AccessKey, sc.SecretKey = srv.AccessKey, srv.SecretKey
	cl, err := s3.NewRaw(sc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	eng := &bench.Engine{Cfg: cfg, Client: cl, Tool: result.Tool{Name: "hector", Version: "test"}}
	r, err := eng.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	return r
}

func TestEachTierGetsItsOwnObjects(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()

	classes := []string{"STANDARD", "STANDARD_IA", "ONEZONE_IA"}
	r := classRun(t, srv, classes, []string{s3.OpPut, s3.OpGet, s3.OpHead})

	// Every object the run left behind must be in the class its key says.
	// If seeding or the key namespace leaked between tiers, this is where
	// it shows.
	byClass := map[string]int{}
	for _, k := range srv.Keys() {
		got := srv.Class(k)
		byClass[got]++
		seg := keySegment(k)
		if seg == "" {
			t.Fatalf("key %q has no class segment: tiers would share objects", k)
		}
		if !strings.EqualFold(seg, strings.ReplaceAll(got, "_", "-")) &&
			!strings.EqualFold(seg, got) {
			t.Errorf("object %q is in class %q but its key says %q", k, got, seg)
		}
	}
	for _, c := range classes {
		if byClass[c] == 0 {
			t.Errorf("no objects were written in %s", c)
		}
	}

	// And every cell is labelled with the class it ran in.
	seen := map[string]bool{}
	for _, c := range r.Cells {
		if c.StorageClass == "" {
			t.Errorf("%s cell has no storage class recorded", c.Op)
		}
		seen[c.StorageClass] = true
		if c.Ops == 0 {
			t.Errorf("%s in %s did no work", c.Op, c.StorageClass)
		}
		if c.Errors > 0 {
			t.Errorf("%s in %s had %d errors: %v", c.Op, c.StorageClass, c.Errors, c.ErrorCodes)
		}
	}
	for _, c := range classes {
		if !seen[c] {
			t.Errorf("no cells ran for %s", c)
		}
	}
}

// keySegment pulls the class out of a key like
// "hector-xxxx/seed/STANDARD-IA/65536/000000".
func keySegment(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		if (p == "seed" || p == "w" || p == "c" || p == "d") && i+1 < len(parts) {
			return parts[i+1]
		}
	}
	return ""
}

// A tier that cannot serve a read gets its write cells and nothing that
// would only collect errors.
func TestArchiveTierRunsWhatItCan(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()

	r := classRun(t, srv, []string{"STANDARD", "DEEP_ARCHIVE"},
		[]string{s3.OpPut, s3.OpGet, s3.OpHead, s3.OpDelete})

	for _, c := range r.Cells {
		if c.StorageClass == "DEEP_ARCHIVE" && c.Op == s3.OpGet {
			t.Error("a GET was run against DEEP_ARCHIVE, which cannot serve one")
		}
		if c.Errors > 0 {
			t.Errorf("%s in %s had %d errors: %v", c.Op, c.StorageClass, c.Errors, c.ErrorCodes)
		}
	}
	// The writes and the metadata operations still happened.
	for _, want := range []string{s3.OpPut, s3.OpHead, s3.OpDelete} {
		found := false
		for _, c := range r.Cells {
			if c.StorageClass == "DEEP_ARCHIVE" && c.Op == want {
				found = true
			}
		}
		if !found {
			t.Errorf("%s works against an archive tier and should have run", want)
		}
	}
}
