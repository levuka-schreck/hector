//go:build windows

package bench

import (
	"syscall"
	"unsafe"
)

// maxFDs has no Windows equivalent: handles are limited by memory, not by a
// per-process ceiling worth reporting.
func maxFDs() uint64 { return 0 }

func memBytes() int64 {
	var ms struct {
		length, load                                     uint32
		totalPhys, availPhys, totalPage, availPage       uint64
		totalVirtual, availVirtual, availExtendedVirtual uint64
	}
	ms.length = uint32(unsafe.Sizeof(ms))
	proc := syscall.NewLazyDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")
	if r, _, _ := proc.Call(uintptr(unsafe.Pointer(&ms))); r == 0 {
		return 0
	}
	return int64(ms.totalPhys)
}
