//go:build !windows

package clock

import "time"

var base = time.Now()

// Now returns monotonic nanoseconds since process start. On Linux this is
// one vDSO clock_gettime call (about 20 ns, nanosecond resolution).
func Now() int64 { return int64(time.Since(base)) }

// Source names the time source for the results file.
func Source() string { return "Go monotonic clock" }
