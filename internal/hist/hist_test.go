package hist

import (
	"math"
	"math/rand/v2"
	"sort"
	"testing"
)

func TestQuantileAccuracy(t *testing.T) {
	h := New()
	r := rand.New(rand.NewPCG(1, 2))
	vals := make([]float64, 200000)
	for i := range vals {
		v := int64(math.Exp(r.NormFloat64()*1.2 + 9)) // log-normal around ~8 µs
		vals[i] = float64(v)
		h.Record(v)
	}
	sort.Float64s(vals)
	for _, q := range []float64{0.5, 0.9, 0.99, 0.999} {
		exact := vals[int(math.Ceil(q*float64(len(vals))))-1]
		got := h.Quantile(q)
		if rel := math.Abs(got-exact) / exact; rel > 0.02 {
			t.Errorf("q%.3f: got %.0f exact %.0f (%.2f%% off)", q, got, exact, rel*100)
		}
	}
	s := h.Summarize(true)
	if s.Count != uint64(len(vals)) || len(s.Buckets) == 0 {
		t.Fatalf("bad summary %+v", s)
	}
}

func TestIndexRoundTrip(t *testing.T) {
	for _, v := range []int64{0, 1, 63, 64, 65, 127, 128, 129, 1000, 4095, 1 << 20, 123456789, 1 << 39} {
		i := index(v)
		if lo, w := lower(i), width(i); v < lo || v >= lo+w {
			t.Errorf("v=%d idx=%d bucket [%d,%d)", v, i, lo, lo+w)
		}
	}
}
