// Package compare reports what changed between two profiles. Against an
// endpoint the usual question is "what did this change cost me" -- a proxy
// in the path, a different region, a new client setting -- so comparison is
// a first-class output rather than an afterthought.
package compare

import (
	"fmt"
	"io"
	"math"
	"sort"

	"hector/internal/result"
	"hector/internal/s3"
	"hector/internal/units"
)

// Cell is one comparable point.
type Cell struct {
	Op                   string
	ObjectSize, PartSize int64
	Concurrency          int
	Base, New            float64 // throughput
	ChangePct            float64
	BaseTTFB, NewTTFB    float64
	TTFBChangePct        float64
}

// Diff is a whole comparison.
type Diff struct {
	BaseLabel, NewLabel string
	Cells               []Cell
	Compared            int
	Regressions         int
	Improvements        int
	Threshold           float64
	TypicalPct          float64 // geometric mean of the throughput change
	OnlyInBase          int
	OnlyInNew           int
}

func key(c result.Cell) [4]int64 {
	return [4]int64{int64(len(c.Op))<<32 | int64(hash(c.Op)), c.ObjectSize, c.PartSize, int64(c.Concurrency)}
}

func hash(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// Compare matches cells by operation, sizes and concurrency.
func Compare(base, newer *result.Result, threshold float64) *Diff {
	d := &Diff{
		BaseLabel: label(base), NewLabel: label(newer), Threshold: threshold,
	}
	bi := map[[4]int64]result.Cell{}
	for _, c := range base.Cells {
		bi[key(c)] = c
	}
	seen := map[[4]int64]bool{}
	var logSum float64
	for _, n := range newer.Cells {
		k := key(n)
		seen[k] = true
		b, ok := bi[k]
		if !ok {
			d.OnlyInNew++
			continue
		}
		if b.BytesPerSec <= 0 || n.Short || b.Short {
			continue
		}
		cell := Cell{
			Op: n.Op, ObjectSize: n.ObjectSize, PartSize: n.PartSize, Concurrency: n.Concurrency,
			Base: b.BytesPerSec, New: n.BytesPerSec,
			ChangePct: (n.BytesPerSec/b.BytesPerSec - 1) * 100,
		}
		if b.TTFB != nil && n.TTFB != nil && b.TTFB.P50 > 0 {
			cell.BaseTTFB, cell.NewTTFB = b.TTFB.P50, n.TTFB.P50
			cell.TTFBChangePct = (n.TTFB.P50/b.TTFB.P50 - 1) * 100
		}
		d.Cells = append(d.Cells, cell)
		d.Compared++
		logSum += math.Log(1 + cell.ChangePct/100)
		if cell.ChangePct <= -threshold {
			d.Regressions++
		} else if cell.ChangePct >= threshold {
			d.Improvements++
		}
	}
	for k := range bi {
		if !seen[k] {
			d.OnlyInBase++
		}
	}
	if d.Compared > 0 {
		d.TypicalPct = (math.Exp(logSum/float64(d.Compared)) - 1) * 100
	}
	sort.Slice(d.Cells, func(i, j int) bool { return d.Cells[i].ChangePct < d.Cells[j].ChangePct })
	return d
}

func label(r *result.Result) string {
	if r.Label != "" {
		return r.Label
	}
	if r.Endpoint.Bucket != "" {
		return r.Endpoint.Bucket + " " + r.RunID
	}
	return r.RunID
}

// Write prints a comparison.
func Write(w io.Writer, d *Diff) {
	fmt.Fprintf(w, "%s -> %s\n\n", d.BaseLabel, d.NewLabel)
	if d.Compared == 0 {
		fmt.Fprintln(w, "No cells were comparable: the two profiles measured different grids.")
		return
	}
	fmt.Fprintf(w, "%-14s %9s %6s %12s %12s %9s %9s\n",
		"operation", "size", "conc", "before", "after", "change", "ttfb")
	fmt.Fprintln(w, "-------------------------------------------------------------------------------")
	for _, c := range d.Cells {
		ttfb := "-"
		if c.BaseTTFB > 0 {
			ttfb = fmt.Sprintf("%+.0f%%", c.TTFBChangePct)
		}
		fmt.Fprintf(w, "%-14s %9s %6d %12s %12s %+8.1f%% %9s\n",
			s3.OpLabel[c.Op], units.Short(c.ObjectSize), c.Concurrency,
			units.Rate(c.Base), units.Rate(c.New), c.ChangePct, ttfb)
	}
	fmt.Fprintf(w, "\n%d of %d cells regressed by %.0f%% or more, %d improved. Typical change %+.1f%% (geometric mean).\n",
		d.Regressions, d.Compared, d.Threshold, d.Improvements, d.TypicalPct)
	if d.OnlyInBase > 0 || d.OnlyInNew > 0 {
		fmt.Fprintf(w, "%d cells were only in the first profile and %d only in the second; those are not compared.\n",
			d.OnlyInBase, d.OnlyInNew)
	}
}
