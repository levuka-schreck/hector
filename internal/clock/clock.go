// Package clock provides the monotonic time source used for every
// measurement, plus a calibration routine that reports the clock's
// resolution and per-read overhead.
//
// iozone subtracted one "timer resolution" from every measured interval.
// On a nanosecond clock that correction is noise; on a coarse clock it is a
// bias that inflates short measurements (the classic 64 KiB cells that report
// tens of GB/s). hector does not correct intervals. Instead it records the
// calibration in the results and flags cells whose timed region is too short
// to trust.
package clock

import (
	"sort"
	"time"
)

// Calibration describes the timer as observed on this host.
type Calibration struct {
	Source       string  `json:"source"`
	ResolutionNs float64 `json:"resolution_ns"`
	OverheadNs   float64 `json:"overhead_ns"`
}

// Calibrate measures the smallest observable tick and the mean cost of one
// Now() call. It takes a few milliseconds.
func Calibrate() Calibration {
	// Resolution: smallest non-zero step between consecutive readings.
	minStep := int64(1 << 62)
	for trial := 0; trial < 200; trial++ {
		a := Now()
		b := Now()
		for b == a {
			b = Now()
		}
		if d := b - a; d < minStep {
			minStep = d
		}
	}
	// Overhead: median over several batches of back-to-back reads.
	const batch = 20000
	var per []float64
	for trial := 0; trial < 7; trial++ {
		start := Now()
		var sink int64
		for i := 0; i < batch; i++ {
			sink += Now()
		}
		_ = sink
		per = append(per, float64(Now()-start)/batch)
	}
	sort.Float64s(per)
	return Calibration{Source: Source(), ResolutionNs: float64(minStep), OverheadNs: per[len(per)/2]}
}

// Spin busy-waits for d, used to emulate iozone's -J compute delay. It
// returns the time actually spent so the caller can exclude it.
func Spin(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	start := Now()
	target := start + int64(d)
	for Now() < target {
	}
	return Now() - start
}
