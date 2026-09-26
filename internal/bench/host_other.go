//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !windows

package bench

// Somewhere Go builds but hector has no way to ask how much memory or how
// many descriptors it may have. Reporting zero is honest -- the report
// leaves those facts out rather than inventing them -- and, more to the
// point, hector still builds and runs. A profiler that will not compile on
// a machine is of no use to anyone on it.

func memBytes() int64 { return 0 }

func maxFDs() uint64 { return 0 }
