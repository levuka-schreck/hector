// Package units parses and formats byte sizes.
//
// Sizes accept k/m/g/t suffixes and are binary throughout: 1 KiB is 1024
// bytes, 1 MiB is 1048576. Object sizes are given with a suffix, because a
// bare number for an object size is ambiguous in a way a record size never
// was. Results carry raw bytes so nothing downstream has to guess.
package units

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	KiB int64 = 1 << 10
	MiB int64 = 1 << 20
	GiB int64 = 1 << 30
	TiB int64 = 1 << 40
)

// ParseSize parses "512", "64k", "4m", "1.5g", "2t" (case-insensitive).
// A bare number is multiplied by bareUnit.
func ParseSize(s string, bareUnit int64) (int64, error) {
	t := strings.TrimSpace(strings.ToLower(s))
	if t == "" {
		return 0, fmt.Errorf("empty size")
	}
	mult := bareUnit
	switch {
	case strings.HasSuffix(t, "kib"), strings.HasSuffix(t, "kb"):
		t, mult = strings.TrimRight(t, "kib"), KiB
	case strings.HasSuffix(t, "mib"), strings.HasSuffix(t, "mb"):
		t, mult = strings.TrimRight(t, "mib"), MiB
	case strings.HasSuffix(t, "gib"), strings.HasSuffix(t, "gb"):
		t, mult = strings.TrimRight(t, "gib"), GiB
	case strings.HasSuffix(t, "tib"), strings.HasSuffix(t, "tb"):
		t, mult = strings.TrimRight(t, "tib"), TiB
	case strings.HasSuffix(t, "k"):
		t, mult = t[:len(t)-1], KiB
	case strings.HasSuffix(t, "m"):
		t, mult = t[:len(t)-1], MiB
	case strings.HasSuffix(t, "g"):
		t, mult = t[:len(t)-1], GiB
	case strings.HasSuffix(t, "t"):
		t, mult = t[:len(t)-1], TiB
	case strings.HasSuffix(t, "b"):
		t, mult = t[:len(t)-1], 1
	}
	v, err := strconv.ParseFloat(t, 64)
	if err != nil || v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	b := v * float64(mult)
	if b > float64(math.MaxInt64/2) {
		return 0, fmt.Errorf("size %q is too large", s)
	}
	return int64(math.Round(b)), nil
}

// Short formats a size compactly for axis labels: 64K, 1M, 512M, 2G.
func Short(b int64) string {
	switch {
	case b >= TiB && b%TiB == 0:
		return fmt.Sprintf("%dT", b/TiB)
	case b >= GiB && b%GiB == 0:
		return fmt.Sprintf("%dG", b/GiB)
	case b >= MiB && b%MiB == 0:
		return fmt.Sprintf("%dM", b/MiB)
	case b >= KiB && b%KiB == 0:
		return fmt.Sprintf("%dK", b/KiB)
	}
	return Human(b)
}

// Human formats a size for prose: "64 KiB", "1.5 GiB".
func Human(b int64) string {
	f := float64(b)
	switch {
	case b >= TiB:
		return trim(f/float64(TiB)) + " TiB"
	case b >= GiB:
		return trim(f/float64(GiB)) + " GiB"
	case b >= MiB:
		return trim(f/float64(MiB)) + " MiB"
	case b >= KiB:
		return trim(f/float64(KiB)) + " KiB"
	}
	return fmt.Sprintf("%d B", b)
}

// Rate formats bytes/second for prose: "812 MiB/s", "5.2 GiB/s".
func Rate(bps float64) string {
	switch {
	case bps >= float64(GiB):
		return trim(bps/float64(GiB)) + " GiB/s"
	case bps >= float64(MiB):
		return trim(bps/float64(MiB)) + " MiB/s"
	case bps >= float64(KiB):
		return trim(bps/float64(KiB)) + " KiB/s"
	}
	return fmt.Sprintf("%.0f B/s", bps)
}

func trim(v float64) string {
	var s string
	switch {
	case v >= 100:
		s = fmt.Sprintf("%.0f", v)
	case v >= 10:
		s = fmt.Sprintf("%.1f", v)
	default:
		s = fmt.Sprintf("%.2f", v)
	}
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	return s
}

// Duration renders a nanosecond count at a scale a reader can use.
func Duration(ns int64) string {
	switch {
	case ns < 1e3:
		return fmt.Sprintf("%dns", ns)
	case ns < 1e6:
		return fmt.Sprintf("%.0fus", float64(ns)/1e3)
	case ns < 1e9:
		return fmt.Sprintf("%.1fms", float64(ns)/1e6)
	case ns < 60e9:
		return fmt.Sprintf("%.2fs", float64(ns)/1e9)
	}
	return fmt.Sprintf("%.1fm", float64(ns)/60e9)
}

// Count formats a rate that is not a byte rate -- operations per second,
// say -- with enough precision to compare two of them and no more.
func Count(v float64) string {
	switch {
	case v >= 1000:
		return fmt.Sprintf("%.0f", v)
	case v >= 10:
		return fmt.Sprintf("%.1f", v)
	}
	return fmt.Sprintf("%.2f", v)
}
