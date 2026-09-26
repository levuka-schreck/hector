//go:build linux || darwin || freebsd || netbsd || openbsd

package bench

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

// maxFDs is the soft limit on open files. Concurrency above roughly half of
// it will start failing to open sockets, which looks like an endpoint fault
// and is not one.
func maxFDs() uint64 {
	var l syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &l); err != nil {
		return 0
	}
	return uint64(l.Cur)
}

// memBytes is total RAM, read from /proc where it exists. It matters
// because object bodies are generated, not read from disk, and a profile
// with very large objects and high concurrency can be memory-bound.
func memBytes() int64 {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		f := strings.Fields(line)
		if len(f) >= 2 {
			if kb, err := strconv.ParseInt(f[1], 10, 64); err == nil {
				return kb * 1024
			}
		}
	}
	return 0
}
