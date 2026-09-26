//go:build windows && !(amd64 || arm64 || 386)

package clock

const haveTicks = false

func ticks() uint64 { return 0 }
