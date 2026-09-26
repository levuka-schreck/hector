// Package hist is a small log-linear latency histogram in the spirit of
// HdrHistogram: every power-of-two range is split into 64 linear
// sub-buckets, so any recorded value is known to within ~1.6%. Recording is
// branch-light and allocation-free, which matters because it sits inside the
// timed loop.
package hist

import (
	"math"
	"math/bits"
)

const (
	subBits    = 6
	subCount   = 1 << subBits // 64 linear sub-buckets per octave
	maxExp     = 40           // 2^40 ns ≈ 18 minutes; larger values clamp
	numBuckets = subCount + (maxExp-subBits)*subCount
)

// Histogram records non-negative nanosecond latencies.
type Histogram struct {
	counts [numBuckets]uint64
	n      uint64
	sum    float64
	min    int64
	max    int64
}

// New returns an empty histogram.
func New() *Histogram { return &Histogram{min: math.MaxInt64} }

func index(v int64) int {
	if v < subCount {
		if v < 0 {
			return 0
		}
		return int(v)
	}
	e := bits.Len64(uint64(v)) - 1
	if e >= maxExp {
		return numBuckets - 1
	}
	shift := e - subBits
	return subCount + (e-subBits)*subCount + int(v>>shift) - subCount
}

func lower(idx int) int64 {
	if idx < subCount {
		return int64(idx)
	}
	k := idx - subCount
	e := k/subCount + subBits
	return int64(subCount+k%subCount) << (e - subBits)
}

func width(idx int) int64 {
	if idx < subCount {
		return 1
	}
	e := (idx-subCount)/subCount + subBits
	return 1 << (e - subBits)
}

// Record adds one observation.
func (h *Histogram) Record(ns int64) {
	h.counts[index(ns)]++
	h.n++
	h.sum += float64(ns)
	if ns < h.min {
		h.min = ns
	}
	if ns > h.max {
		h.max = ns
	}
}

// Count is the number of observations.
func (h *Histogram) Count() uint64 { return h.n }

// Merge adds all observations from o.
func (h *Histogram) Merge(o *Histogram) {
	if o == nil || o.n == 0 {
		return
	}
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.sum += o.sum
	if o.min < h.min {
		h.min = o.min
	}
	if o.max > h.max {
		h.max = o.max
	}
}

// Quantile returns the value at quantile q in [0,1], reported as the
// midpoint of the containing bucket and clamped to the observed range.
func (h *Histogram) Quantile(q float64) float64 {
	if h.n == 0 {
		return 0
	}
	if q <= 0 {
		return float64(h.min)
	}
	if q >= 1 {
		return float64(h.max)
	}
	target := uint64(math.Ceil(q * float64(h.n)))
	var cum uint64
	for i, c := range h.counts {
		cum += c
		if cum >= target {
			v := float64(lower(i)) + float64(width(i)-1)/2
			return math.Max(float64(h.min), math.Min(float64(h.max), v))
		}
	}
	return float64(h.max)
}

// Summary is the JSON form of a histogram.
type Summary struct {
	Count  uint64  `json:"count"`
	MinNs  int64   `json:"min_ns"`
	MeanNs float64 `json:"mean_ns"`
	P50    float64 `json:"p50_ns"`
	P90    float64 `json:"p90_ns"`
	P99    float64 `json:"p99_ns"`
	P999   float64 `json:"p999_ns"`
	P9999  float64 `json:"p9999_ns"`
	MaxNs  int64   `json:"max_ns"`
	// Buckets is present only when full histograms were requested:
	// pairs of [bucket lower bound ns, count].
	Buckets [][2]int64 `json:"buckets,omitempty"`
}

// Summarize computes the standard percentile set.
func (h *Histogram) Summarize(withBuckets bool) *Summary {
	if h == nil || h.n == 0 {
		return nil
	}
	s := &Summary{
		Count:  h.n,
		MinNs:  h.min,
		MeanNs: h.sum / float64(h.n),
		P50:    h.Quantile(0.50),
		P90:    h.Quantile(0.90),
		P99:    h.Quantile(0.99),
		P999:   h.Quantile(0.999),
		P9999:  h.Quantile(0.9999),
		MaxNs:  h.max,
	}
	if withBuckets {
		for i, c := range h.counts {
			if c > 0 {
				s.Buckets = append(s.Buckets, [2]int64{lower(i), int64(c)})
			}
		}
	}
	return s
}
