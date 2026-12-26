//go:build !amd64 || !gc || race

package xsync

import (
	"sync/atomic"
	"unsafe"
)

// Sequentially consistent stores are also release stores. On arm64, they are
// STLR instructions, so there is nothing to win there.

func storeReleaseInt32(addr *int32, val int32) {
	atomic.StoreInt32(addr, val)
}

func storeReleaseInt64(addr *int64, val int64) {
	atomic.StoreInt64(addr, val)
}

func storeReleaseUint32(addr *uint32, val uint32) {
	atomic.StoreUint32(addr, val)
}

func storeReleaseUint64(addr *uint64, val uint64) {
	atomic.StoreUint64(addr, val)
}

func storeReleasePointer(addr *unsafe.Pointer, val unsafe.Pointer) {
	atomic.StorePointer(addr, val)
}
