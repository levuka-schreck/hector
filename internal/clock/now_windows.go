//go:build windows

package clock

import (
	"sync"
	"syscall"
	"unsafe"
)

// Go's monotonic clock on Windows reads the kernel's interrupt time, which
// only advances at clock-interrupt ticks: 15.6 ms by default, 0.5 to 1 ms
// at best. Measured under Wine it stepped by 1 to 3 ms, so every cell
// shorter than that read as zero. QueryPerformanceCounter has 100 ns
// resolution, but calling it from Go costs ~170 ns and heap-allocates its
// out-parameter on every call, which is unacceptable inside a timed loop.
//
// So the clock reads the CPU's counter directly (RDTSC on x86, CNTVCT_EL0
// on ARM64, both readable from user mode on Windows), calibrated against
// QueryPerformanceCounter at start-up. If the counter looks unusable the
// clock falls back to QueryPerformanceCounter.

var (
	kernel32   = syscall.NewLazyDLL("kernel32.dll")
	procQPC    = kernel32.NewProc("QueryPerformanceCounter")
	procQPF    = kernel32.NewProc("QueryPerformanceFrequency")
	qpcFreq    int64
	qpcBase    int64
	tickBase   uint64
	nsPerTick  float64
	useTicks   bool
	source     = "QueryPerformanceCounter"
	qpcMu      sync.Mutex
	qpcScratch int64
)

func qpc() int64 {
	qpcMu.Lock()
	procQPC.Call(uintptr(unsafe.Pointer(&qpcScratch)))
	v := qpcScratch
	qpcMu.Unlock()
	return v
}

func init() {
	var f int64
	procQPF.Call(uintptr(unsafe.Pointer(&f)))
	if f <= 0 {
		f = 1
	}
	qpcFreq = f
	qpcBase = qpc()
	if !haveTicks {
		return
	}
	// Calibrate over ~40 ms against QueryPerformanceCounter, twice, and
	// only trust the counter if both measurements agree.
	measure := func() float64 {
		q0, t0 := qpc(), ticks()
		for qpc()-q0 < qpcFreq/25 {
		}
		q1, t1 := qpc(), ticks()
		if t1 <= t0 {
			return 0
		}
		return float64(q1-q0) / float64(qpcFreq) * 1e9 / float64(t1-t0)
	}
	a, b := measure(), measure()
	if a <= 0 || b <= 0 || a/b > 1.001 || b/a > 1.001 || 1/a < 1e6/1e9 || 1/a > 1e10/1e9 {
		return // not constant-rate or implausible: keep QueryPerformanceCounter
	}
	nsPerTick = (a + b) / 2
	tickBase = ticks()
	useTicks = true
	source = "CPU counter calibrated against QueryPerformanceCounter"
}

// Now returns monotonic nanoseconds since process start.
func Now() int64 {
	if useTicks {
		return int64(float64(ticks()-tickBase) * nsPerTick)
	}
	d := qpc() - qpcBase
	return d/qpcFreq*1e9 + d%qpcFreq*1e9/qpcFreq
}

// Source names the time source for the results file.
func Source() string { return source }
