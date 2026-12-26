//go:build gc && !race

package xsync

import (
	"sync/atomic"
	"unsafe"
)

// sync/atomic stores are XCHG instructions on amd64, i.e. full barriers.
// A release store only needs a MOV, since the CPU doesn't reorder a store with
// the loads and stores that precede it.
//
// A plain Go store alone is not enough, as the compiler may merge it with
// the previous store to an adjacent address into a single wider store. If
// that one crosses a cache line, it is not atomic, so the value may become
// visible before the data it guards. An atomic load placed before the store
// prevents that: the compiler keeps the order of memory operations around
// it. The load is a MOV from a cache line that is never written, so it's
// almost free.
//
// This relies on the behavior of the gc compiler that is not documented.
// TestAtomicReleaseCodegen checks the generated code. StoreRel from
// internal/runtime/atomic is not an alternative: apart from being
// inaccessible, it's an XCHG on amd64 too.
//
// The race detector would report the plain stores, hence the build tag.

var compilerBarrier struct {
	// Padding to prevent false sharing.
	_ [cacheLineSize]byte
	v uint32
	_ [cacheLineSize]byte
}

func storeReleaseInt32(addr *int32, val int32) {
	atomic.LoadUint32(&compilerBarrier.v)
	*addr = val
}

func storeReleaseInt64(addr *int64, val int64) {
	atomic.LoadUint32(&compilerBarrier.v)
	*addr = val
}

func storeReleaseUint32(addr *uint32, val uint32) {
	atomic.LoadUint32(&compilerBarrier.v)
	*addr = val
}

func storeReleaseUint64(addr *uint64, val uint64) {
	atomic.LoadUint32(&compilerBarrier.v)
	*addr = val
}

func storeReleasePointer(addr *unsafe.Pointer, val unsafe.Pointer) {
	atomic.LoadUint32(&compilerBarrier.v)
	*addr = val
}
