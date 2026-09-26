//go:build windows && (amd64 || arm64 || 386)

package clock

const haveTicks = true

// ticks reads the CPU's constant-rate counter (see ticks_windows_*.s).
func ticks() uint64
