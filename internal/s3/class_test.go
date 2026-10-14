package s3_test

import (
	"context"
	"strings"
	"testing"

	"hector/internal/s3"
	"hector/internal/s3test"
)

// A storage class is only worth sweeping if it actually reaches the
// endpoint. These check the header arrives on the operations S3 accepts it
// on, and stays off the one it rejects.

func TestStorageClassReachesTheEndpoint(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	ctx := context.Background()
	const size = 64 << 10

	if r := c.Put(ctx, "plain", size, body(t, size), s3.Opts{StorageClass: "STANDARD_IA"}); r.Err != nil {
		t.Fatalf("put: %v", r.Err)
	}
	if got := srv.Class("plain"); got != "STANDARD_IA" {
		t.Errorf("PUT stored class %q, want STANDARD_IA", got)
	}

	// A multipart upload takes the class on its create, and the finished
	// object must come out in that class.
	const big = 11 << 20
	if r := c.MultipartPut(ctx, "big", big, 5<<20, 2, body(t, big),
		s3.Opts{StorageClass: "ONEZONE_IA"}); r.Err != nil {
		t.Fatalf("multipart put: %v", r.Err)
	}
	if got := srv.Class("big"); got != "ONEZONE_IA" {
		t.Errorf("multipart stored class %q, want ONEZONE_IA", got)
	}

	// A copy may move an object to a different class.
	if r := c.Copy(ctx, "plain", "copied", s3.Opts{StorageClass: "GLACIER_IR"}); r.Err != nil {
		t.Fatalf("copy: %v", r.Err)
	}
	if got := srv.Class("copied"); got != "GLACIER_IR" {
		t.Errorf("COPY stored class %q, want GLACIER_IR", got)
	}

	// A copy without one keeps the source's class, as S3 does.
	if r := c.Copy(ctx, "plain", "copied2", s3.Opts{}); r.Err != nil {
		t.Fatalf("copy: %v", r.Err)
	}
	if got := srv.Class("copied2"); got != "STANDARD_IA" {
		t.Errorf("a copy with no class stored %q, want the source's STANDARD_IA", got)
	}
}

// No class asked for means no header, so the bucket's own default applies
// rather than hector silently choosing STANDARD for everyone.
func TestNoStorageClassSendsNoHeader(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	const size = 4096
	if r := c.Put(context.Background(), "k", size, body(t, size), s3.Opts{}); r.Err != nil {
		t.Fatal(r.Err)
	}
	if got := srv.Class("k"); got != "" {
		t.Errorf("stored class %q, want none: the bucket's default should apply", got)
	}
}

// The signature covers x-amz-* headers, so a storage class that did not
// survive signing would fail here rather than silently going missing.
func TestStorageClassIsSigned(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	const size = 4096
	for _, class := range []string{"STANDARD", "STANDARD_IA", "INTELLIGENT_TIERING", "WARM_BLOB"} {
		r := c.Put(context.Background(), "k-"+class, size, body(t, size), s3.Opts{StorageClass: class})
		if r.Err != nil {
			t.Errorf("put with class %q: %v", class, r.Err)
		}
	}
}

// Reading an archived object fails until it is restored. hector skips those
// cells rather than running them, but the client must report the failure
// honestly if one is ever attempted.
func TestArchivedObjectsCannotBeRead(t *testing.T) {
	srv := s3test.New("hector-test")
	defer srv.Close()
	c := newClient(t, srv, nil)
	ctx := context.Background()
	const size = 4096

	if r := c.Put(ctx, "cold", size, body(t, size), s3.Opts{StorageClass: "DEEP_ARCHIVE"}); r.Err != nil {
		t.Fatal(r.Err)
	}
	got := c.Get(ctx, "cold")
	if got.Err == nil {
		t.Fatal("reading an archived object should fail until it is restored")
	}
	if !strings.Contains(got.Err.Error(), "InvalidObjectState") {
		t.Errorf("want InvalidObjectState, got %v", got.Err)
	}
	// HEAD still works: metadata is not archived.
	if h := c.Head(ctx, "cold"); h.Err != nil {
		t.Errorf("HEAD of an archived object should work: %v", h.Err)
	}
	// And so does deleting it.
	if d := c.Delete(ctx, "cold"); d.Err != nil {
		t.Errorf("DELETE of an archived object should work: %v", d.Err)
	}
}

func TestClassFacts(t *testing.T) {
	// Hot to cold, which is the order a report plots.
	for i := 1; i < len(s3.KnownClasses); i++ {
		if s3.ClassRank(s3.KnownClasses[i-1]) >= s3.ClassRank(s3.KnownClasses[i]) {
			t.Errorf("%s does not sort before %s", s3.KnownClasses[i-1], s3.KnownClasses[i])
		}
	}
	if s3.ClassRank("WARM_BLOB") != len(s3.KnownClasses) {
		t.Error("an endpoint's own class should sort after the ones AWS defines")
	}
	// Case should not matter: these come from a command line.
	if s3.ClassRank("standard_ia") != s3.ClassRank("STANDARD_IA") {
		t.Error("class ranking should ignore case")
	}
	if !s3.KnownClass("GLACIER_IR") || s3.KnownClass("WARM_BLOB") {
		t.Error("KnownClass disagrees with the list it is built from")
	}
	if s3.NormalizeClass("  standard_ia  ") != "STANDARD_IA" {
		t.Error("a class should be trimmed and upper-cased for the wire")
	}
}

func TestArchiveAndBilling(t *testing.T) {
	// Instant retrieval reads like any other class; that is the point of it.
	for _, c := range []string{"GLACIER", "DEEP_ARCHIVE"} {
		if !s3.Archive(c) {
			t.Errorf("%s should need restoring before a read", c)
		}
	}
	for _, c := range []string{"STANDARD", "STANDARD_IA", "ONEZONE_IA", "GLACIER_IR", "INTELLIGENT_TIERING", ""} {
		if s3.Archive(c) {
			t.Errorf("%s reads directly and should not be treated as archived", c)
		}
	}
	// Case and whitespace should not change the answer: these come from a
	// command line.
	if !s3.Archive("  deep_archive ") {
		t.Error("class matching should ignore case and surrounding space")
	}
	for class, days := range map[string]int{
		"STANDARD": 0, "STANDARD_IA": 30, "ONEZONE_IA": 30,
		"GLACIER_IR": 30, "GLACIER": 90, "DEEP_ARCHIVE": 180,
	} {
		if got := s3.MinBillableDays(class); got != days {
			t.Errorf("%s minimum billable duration %d days, want %d", class, got, days)
		}
	}
	if s3.MinBillableBytes("STANDARD") != 0 {
		t.Error("STANDARD has no minimum billable object size")
	}
	if s3.MinBillableBytes("STANDARD_IA") != 128<<10 {
		t.Error("the IA classes bill a minimum of 128 KiB per object")
	}
}
