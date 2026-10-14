package config_test

import (
	"strings"
	"testing"

	"hector/internal/config"
	"hector/internal/s3"
)

func base(t *testing.T, tune func(*config.Config)) *config.Config {
	t.Helper()
	c := config.Defaults()
	c.Endpoint, c.Bucket = "http://127.0.0.1:9000", "b"
	c.Ops = []string{s3.OpPut, s3.OpGet}
	c.ObjectSizes = []int64{8 << 20}
	if tune != nil {
		tune(c)
	}
	return c
}

func finalize(t *testing.T, c *config.Config) {
	t.Helper()
	if err := c.Finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}
}

// Sweeping tiers must multiply the grid, not replace it: every operation at
// every size runs once per class, because reading out of a tier is as much
// of the question as writing into one.
func TestClassesMultiplyTheGrid(t *testing.T) {
	c := base(t, func(c *config.Config) {
		c.StorageClasses = []string{"STANDARD", "STANDARD_IA"}
		c.ObjectSizes = []int64{1 << 20, 8 << 20}
	})
	finalize(t, c)

	pts := c.Points()
	want := 2 * 2 * 2 // ops x sizes x classes
	if len(pts) != want {
		t.Fatalf("got %d grid points, want %d", len(pts), want)
	}
	seen := map[string]int{}
	for _, p := range pts {
		seen[p.StorageClass]++
	}
	if seen["STANDARD"] != 4 || seen["STANDARD_IA"] != 4 {
		t.Errorf("uneven split across classes: %v", seen)
	}
}

// No class given is one cell with no header, not zero cells.
func TestNoClassStillRuns(t *testing.T) {
	c := base(t, nil)
	finalize(t, c)
	pts := c.Points()
	if len(pts) == 0 {
		t.Fatal("a profile with no storage class should still have a grid")
	}
	for _, p := range pts {
		if p.StorageClass != "" {
			t.Errorf("got class %q where none was asked for", p.StorageClass)
		}
	}
}

// Classes are ordered hot to cold and de-duplicated, whatever order and
// case they arrived in.
func TestClassesAreTidied(t *testing.T) {
	c := base(t, func(c *config.Config) {
		c.StorageClasses = []string{"deep_archive", "STANDARD_IA", "standard", "STANDARD_IA", "  "}
		c.Ops = []string{s3.OpPut}
	})
	finalize(t, c)
	got := strings.Join(c.StorageClasses, ",")
	if got != "STANDARD,STANDARD_IA,DEEP_ARCHIVE" {
		t.Errorf("classes came out as %q, want them upper-cased, de-duplicated and hot-to-cold", got)
	}
}

// An archive tier cannot serve a read, so those cells are left out rather
// than run to collect a wall of InvalidObjectState.
func TestArchiveSkipsTheReadsItCannotServe(t *testing.T) {
	c := base(t, func(c *config.Config) {
		c.Ops = []string{s3.OpPut, s3.OpGet, s3.OpRange, s3.OpHead, s3.OpCopy, s3.OpDelete, s3.OpList}
		c.StorageClasses = []string{"STANDARD", "GLACIER"}
	})
	finalize(t, c)

	byClass := map[string]map[string]bool{}
	for _, p := range c.Points() {
		if byClass[p.StorageClass] == nil {
			byClass[p.StorageClass] = map[string]bool{}
		}
		byClass[p.StorageClass][p.Op] = true
	}
	for _, op := range []string{s3.OpGet, s3.OpRange, s3.OpCopy} {
		if byClass["GLACIER"][op] {
			t.Errorf("%s was scheduled against GLACIER, which cannot serve it", op)
		}
		if !byClass["STANDARD"][op] {
			t.Errorf("%s should still run against STANDARD", op)
		}
	}
	for _, op := range []string{s3.OpPut, s3.OpHead, s3.OpDelete, s3.OpList} {
		if !byClass["GLACIER"][op] {
			t.Errorf("%s works against an archive tier and should have run", op)
		}
	}
	if !warned(c, "cannot be read back") {
		t.Error("skipping those cells should be said out loud, not done quietly")
	}
}

// A profile with nothing left to measure is an error, not an empty report.
func TestArchiveWithOnlyReadsIsRefused(t *testing.T) {
	c := base(t, func(c *config.Config) {
		c.Ops = []string{s3.OpGet, s3.OpRange}
		c.StorageClasses = []string{"DEEP_ARCHIVE"}
	})
	err := c.Finalize()
	if err == nil {
		t.Fatal("a profile that can only read, from a tier that cannot be read, has nothing to do")
	}
	if !strings.Contains(err.Error(), "nothing to measure") {
		t.Errorf("the error should say why: %v", err)
	}
}

// The two ways a tier costs money quietly.
func TestBillingWarnings(t *testing.T) {
	c := base(t, func(c *config.Config) {
		c.Ops = []string{s3.OpPut}
		c.StorageClasses = []string{"DEEP_ARCHIVE"}
	})
	finalize(t, c)
	if !warned(c, "minimum billable duration") {
		t.Error("writing and deleting in DEEP_ARCHIVE is billed for 180 days and should say so")
	}

	c = base(t, func(c *config.Config) {
		c.Ops = []string{s3.OpPut}
		c.ObjectSizes = []int64{4 << 10}
		c.StorageClasses = []string{"STANDARD_IA"}
	})
	finalize(t, c)
	if !warned(c, "bills a minimum of") {
		t.Error("4 KiB objects in an IA class are billed at 128 KiB and should say so")
	}

	// STANDARD has neither minimum, so neither warning belongs.
	c = base(t, func(c *config.Config) {
		c.Ops = []string{s3.OpPut}
		c.StorageClasses = []string{"STANDARD"}
	})
	finalize(t, c)
	if warned(c, "minimum billable") || warned(c, "bills a minimum") {
		t.Errorf("STANDARD has no minimums and should not warn: %v", c.Warnings)
	}
}

// An endpoint's own tier is not a typo to be rejected, but it is worth
// mentioning in case it was one.
func TestUnknownClassIsPassedThroughWithANote(t *testing.T) {
	c := base(t, func(c *config.Config) {
		c.Ops = []string{s3.OpPut}
		c.StorageClasses = []string{"WARM_BLOB"}
	})
	finalize(t, c)
	if len(c.StorageClasses) != 1 || c.StorageClasses[0] != "WARM_BLOB" {
		t.Errorf("an unknown class should be sent as given, got %v", c.StorageClasses)
	}
	if !warned(c, "not a storage class AWS defines") {
		t.Error("an unrecognised class should be mentioned, in case it is a typo")
	}
}

func warned(c *config.Config, substr string) bool {
	for _, w := range c.Warnings {
		if strings.Contains(w, substr) {
			return true
		}
	}
	return false
}
