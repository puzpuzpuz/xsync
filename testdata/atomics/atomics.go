// Package atomics holds the functions that TestAtomicReleaseCodegen compiles
// in order to check the generated code.
package atomics

import "github.com/puzpuzpuz/xsync/v4"

// Data and flag are adjacent, but belong to different cache lines.
type message struct {
	_    [60]byte
	data uint32
	flag xsync.Uint32
}

func Publish(m *message) {
	m.data = 1
	m.flag.StoreRelease(1)
}

func StoreTwice(v *xsync.Uint64) {
	v.StoreRelease(1)
	v.StoreRelease(2)
}

func StorePointer(p *xsync.Pointer[int], v *int) {
	p.StoreRelease(v)
}

func WaitForChange(v *xsync.Uint32) {
	old := v.LoadRelaxed()
	for v.LoadRelaxed() == old {
	}
}
