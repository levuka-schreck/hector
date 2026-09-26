package hist

import "fmt"

// Wire is a histogram in a form that can be sent between machines and
// merged exactly on arrival. Only non-empty buckets travel, so a typical
// test's histogram is a few hundred bytes rather than a fixed array.
//
// Cluster agents send this rather than a Summary: quantiles of quantiles
// are not quantiles, so the master merges raw buckets and summarises once.
type Wire struct {
	Buckets map[int]uint64 `json:"buckets"`
	Count   uint64         `json:"count"`
	SumNs   float64        `json:"sum_ns"`
	MinNs   int64          `json:"min_ns"`
	MaxNs   int64          `json:"max_ns"`
}

// Encode returns h in transportable form, or nil if nothing was recorded.
func (h *Histogram) Encode() *Wire {
	if h == nil || h.n == 0 {
		return nil
	}
	w := &Wire{Buckets: make(map[int]uint64), Count: h.n, SumNs: h.sum, MinNs: h.min, MaxNs: h.max}
	for i, c := range h.counts {
		if c != 0 {
			w.Buckets[i] = c
		}
	}
	return w
}

// Decode rebuilds a histogram from the wire. A bucket index from a peer
// built with different bucket parameters is rejected rather than silently
// folded into the wrong bucket.
func (w *Wire) Decode() (*Histogram, error) {
	h := New()
	if w == nil || w.Count == 0 {
		return h, nil
	}
	var total uint64
	for i, c := range w.Buckets {
		if i < 0 || i >= numBuckets {
			return nil, fmt.Errorf("histogram bucket %d is outside 0..%d: peer uses different bucket parameters", i, numBuckets-1)
		}
		h.counts[i] += c
		total += c
	}
	if total != w.Count {
		return nil, fmt.Errorf("histogram counts sum to %d but the total says %d", total, w.Count)
	}
	h.n, h.sum, h.min, h.max = w.Count, w.SumNs, w.MinNs, w.MaxNs
	return h, nil
}
