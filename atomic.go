package xsync

import (
	"sync/atomic"
	"unsafe"
)

// Notes on the memory orderings:
//
// sync/atomic operations are sequentially consistent, so they are a valid
// implementation of any weaker ordering. We only deviate from them when there
// is something to win without an assembly function, as those are not inlined.
// That's release (and relaxed) stores on amd64: see atomic_release_amd64.go.
//
// Relaxed loads must not be implemented as plain loads. The compiler assumes
// that there are no data races and may reuse a previously loaded value, which
// turns loops waiting for a change into infinite ones.

// An Int32 is an atomic int32 that supports acquire, release and relaxed
// memory orderings in addition to the sequentially consistent operations
// of [atomic.Int32]. The zero value is zero.
//
// Use sync/atomic unless you are sure that a weaker ordering is enough:
// see the package documentation for the details.
//
// An Int32 must not be copied after first use.
type Int32 struct {
	// Makes go vet report copies.
	_ [0]atomic.Int32
	v int32
}

// Load atomically loads and returns the value. It is sequentially
// consistent.
func (x *Int32) Load() int32 {
	return atomic.LoadInt32(&x.v)
}

// LoadAcquire atomically loads and returns the value with acquire
// ordering: if it returns a value written by StoreRelease, everything
// written before that StoreRelease call is visible after LoadAcquire.
func (x *Int32) LoadAcquire() int32 {
	return atomic.LoadInt32(&x.v)
}

// LoadRelaxed atomically loads and returns the value. It gives no
// guarantees about the order of other memory operations.
func (x *Int32) LoadRelaxed() int32 {
	return atomic.LoadInt32(&x.v)
}

// Store atomically stores val. It is sequentially consistent.
func (x *Int32) Store(val int32) {
	atomic.StoreInt32(&x.v, val)
}

// StoreRelease atomically stores val with release ordering: everything
// written before it is visible to a goroutine that gets val from
// LoadAcquire. Loads that follow StoreRelease may complete before the
// value becomes visible to other goroutines. Use Store if that matters.
func (x *Int32) StoreRelease(val int32) {
	storeReleaseInt32(&x.v, val)
}

// StoreRelaxed atomically stores val. It gives no guarantees about the
// order of other memory operations.
func (x *Int32) StoreRelaxed(val int32) {
	storeReleaseInt32(&x.v, val)
}

// Swap atomically stores new and returns the previous value. It is
// sequentially consistent.
func (x *Int32) Swap(new int32) (old int32) {
	return atomic.SwapInt32(&x.v, new)
}

// CompareAndSwap atomically replaces old with new and reports whether
// it did. It is sequentially consistent.
func (x *Int32) CompareAndSwap(old, new int32) (swapped bool) {
	return atomic.CompareAndSwapInt32(&x.v, old, new)
}

// Add atomically adds delta and returns the new value. It is
// sequentially consistent.
func (x *Int32) Add(delta int32) (new int32) {
	return atomic.AddInt32(&x.v, delta)
}

// An Int64 is an atomic int64 that supports acquire, release and relaxed
// memory orderings in addition to the sequentially consistent operations
// of [atomic.Int64]. The zero value is zero.
//
// Use sync/atomic unless you are sure that a weaker ordering is enough:
// see the package documentation for the details.
//
// An Int64 must not be copied after first use.
type Int64 struct {
	// Makes go vet report copies and guarantees 8 byte alignment on
	// 32-bit archs.
	_ [0]atomic.Int64
	v int64
}

// Load atomically loads and returns the value. It is sequentially
// consistent.
func (x *Int64) Load() int64 {
	return atomic.LoadInt64(&x.v)
}

// LoadAcquire atomically loads and returns the value with acquire
// ordering: if it returns a value written by StoreRelease, everything
// written before that StoreRelease call is visible after LoadAcquire.
func (x *Int64) LoadAcquire() int64 {
	return atomic.LoadInt64(&x.v)
}

// LoadRelaxed atomically loads and returns the value. It gives no
// guarantees about the order of other memory operations.
func (x *Int64) LoadRelaxed() int64 {
	return atomic.LoadInt64(&x.v)
}

// Store atomically stores val. It is sequentially consistent.
func (x *Int64) Store(val int64) {
	atomic.StoreInt64(&x.v, val)
}

// StoreRelease atomically stores val with release ordering: everything
// written before it is visible to a goroutine that gets val from
// LoadAcquire. Loads that follow StoreRelease may complete before the
// value becomes visible to other goroutines. Use Store if that matters.
func (x *Int64) StoreRelease(val int64) {
	storeReleaseInt64(&x.v, val)
}

// StoreRelaxed atomically stores val. It gives no guarantees about the
// order of other memory operations.
func (x *Int64) StoreRelaxed(val int64) {
	storeReleaseInt64(&x.v, val)
}

// Swap atomically stores new and returns the previous value. It is
// sequentially consistent.
func (x *Int64) Swap(new int64) (old int64) {
	return atomic.SwapInt64(&x.v, new)
}

// CompareAndSwap atomically replaces old with new and reports whether
// it did. It is sequentially consistent.
func (x *Int64) CompareAndSwap(old, new int64) (swapped bool) {
	return atomic.CompareAndSwapInt64(&x.v, old, new)
}

// Add atomically adds delta and returns the new value. It is
// sequentially consistent.
func (x *Int64) Add(delta int64) (new int64) {
	return atomic.AddInt64(&x.v, delta)
}

// A Uint32 is an atomic uint32 that supports acquire, release and relaxed
// memory orderings in addition to the sequentially consistent operations
// of [atomic.Uint32]. The zero value is zero.
//
// Use sync/atomic unless you are sure that a weaker ordering is enough:
// see the package documentation for the details.
//
// A Uint32 must not be copied after first use.
type Uint32 struct {
	// Makes go vet report copies.
	_ [0]atomic.Uint32
	v uint32
}

// Load atomically loads and returns the value. It is sequentially
// consistent.
func (x *Uint32) Load() uint32 {
	return atomic.LoadUint32(&x.v)
}

// LoadAcquire atomically loads and returns the value with acquire
// ordering: if it returns a value written by StoreRelease, everything
// written before that StoreRelease call is visible after LoadAcquire.
func (x *Uint32) LoadAcquire() uint32 {
	return atomic.LoadUint32(&x.v)
}

// LoadRelaxed atomically loads and returns the value. It gives no
// guarantees about the order of other memory operations.
func (x *Uint32) LoadRelaxed() uint32 {
	return atomic.LoadUint32(&x.v)
}

// Store atomically stores val. It is sequentially consistent.
func (x *Uint32) Store(val uint32) {
	atomic.StoreUint32(&x.v, val)
}

// StoreRelease atomically stores val with release ordering: everything
// written before it is visible to a goroutine that gets val from
// LoadAcquire. Loads that follow StoreRelease may complete before the
// value becomes visible to other goroutines. Use Store if that matters.
func (x *Uint32) StoreRelease(val uint32) {
	storeReleaseUint32(&x.v, val)
}

// StoreRelaxed atomically stores val. It gives no guarantees about the
// order of other memory operations.
func (x *Uint32) StoreRelaxed(val uint32) {
	storeReleaseUint32(&x.v, val)
}

// Swap atomically stores new and returns the previous value. It is
// sequentially consistent.
func (x *Uint32) Swap(new uint32) (old uint32) {
	return atomic.SwapUint32(&x.v, new)
}

// CompareAndSwap atomically replaces old with new and reports whether
// it did. It is sequentially consistent.
func (x *Uint32) CompareAndSwap(old, new uint32) (swapped bool) {
	return atomic.CompareAndSwapUint32(&x.v, old, new)
}

// Add atomically adds delta and returns the new value. It is
// sequentially consistent.
func (x *Uint32) Add(delta uint32) (new uint32) {
	return atomic.AddUint32(&x.v, delta)
}

// A Uint64 is an atomic uint64 that supports acquire, release and relaxed
// memory orderings in addition to the sequentially consistent operations
// of [atomic.Uint64]. The zero value is zero.
//
// Use sync/atomic unless you are sure that a weaker ordering is enough:
// see the package documentation for the details.
//
// A Uint64 must not be copied after first use.
type Uint64 struct {
	// Makes go vet report copies and guarantees 8 byte alignment on
	// 32-bit archs.
	_ [0]atomic.Uint64
	v uint64
}

// Load atomically loads and returns the value. It is sequentially
// consistent.
func (x *Uint64) Load() uint64 {
	return atomic.LoadUint64(&x.v)
}

// LoadAcquire atomically loads and returns the value with acquire
// ordering: if it returns a value written by StoreRelease, everything
// written before that StoreRelease call is visible after LoadAcquire.
func (x *Uint64) LoadAcquire() uint64 {
	return atomic.LoadUint64(&x.v)
}

// LoadRelaxed atomically loads and returns the value. It gives no
// guarantees about the order of other memory operations.
func (x *Uint64) LoadRelaxed() uint64 {
	return atomic.LoadUint64(&x.v)
}

// Store atomically stores val. It is sequentially consistent.
func (x *Uint64) Store(val uint64) {
	atomic.StoreUint64(&x.v, val)
}

// StoreRelease atomically stores val with release ordering: everything
// written before it is visible to a goroutine that gets val from
// LoadAcquire. Loads that follow StoreRelease may complete before the
// value becomes visible to other goroutines. Use Store if that matters.
func (x *Uint64) StoreRelease(val uint64) {
	storeReleaseUint64(&x.v, val)
}

// StoreRelaxed atomically stores val. It gives no guarantees about the
// order of other memory operations.
func (x *Uint64) StoreRelaxed(val uint64) {
	storeReleaseUint64(&x.v, val)
}

// Swap atomically stores new and returns the previous value. It is
// sequentially consistent.
func (x *Uint64) Swap(new uint64) (old uint64) {
	return atomic.SwapUint64(&x.v, new)
}

// CompareAndSwap atomically replaces old with new and reports whether
// it did. It is sequentially consistent.
func (x *Uint64) CompareAndSwap(old, new uint64) (swapped bool) {
	return atomic.CompareAndSwapUint64(&x.v, old, new)
}

// Add atomically adds delta and returns the new value. It is
// sequentially consistent.
func (x *Uint64) Add(delta uint64) (new uint64) {
	return atomic.AddUint64(&x.v, delta)
}

// A Pointer is an atomic pointer of type *T that supports acquire, release
// and relaxed memory orderings in addition to the sequentially consistent
// operations of [atomic.Pointer]. The zero value is a nil *T.
//
// Use sync/atomic unless you are sure that a weaker ordering is enough:
// see the package documentation for the details.
//
// A Pointer must not be copied after first use.
type Pointer[T any] struct {
	// Makes go vet report copies and disallows conversions between
	// Pointer types.
	_ [0]atomic.Pointer[T]
	v unsafe.Pointer // *T
}

// Load atomically loads and returns the pointer. It is sequentially
// consistent.
func (x *Pointer[T]) Load() *T {
	return (*T)(atomic.LoadPointer(&x.v))
}

// LoadAcquire atomically loads and returns the pointer with acquire
// ordering: if it returns a pointer written by StoreRelease, everything
// written before that StoreRelease call is visible after LoadAcquire.
func (x *Pointer[T]) LoadAcquire() *T {
	return (*T)(atomic.LoadPointer(&x.v))
}

// LoadRelaxed atomically loads and returns the pointer. It gives no
// guarantees about the order of other memory operations, so the pointed
// value may be not fully visible yet.
func (x *Pointer[T]) LoadRelaxed() *T {
	return (*T)(atomic.LoadPointer(&x.v))
}

// Store atomically stores val. It is sequentially consistent.
func (x *Pointer[T]) Store(val *T) {
	atomic.StorePointer(&x.v, unsafe.Pointer(val))
}

// StoreRelease atomically stores val with release ordering: everything
// written before it, including the pointed value, is visible to a
// goroutine that gets val from LoadAcquire. Loads that follow
// StoreRelease may complete before the pointer becomes visible to other
// goroutines. Use Store if that matters.
func (x *Pointer[T]) StoreRelease(val *T) {
	storeReleasePointer(&x.v, unsafe.Pointer(val))
}

// StoreRelaxed atomically stores val. It gives no guarantees about the
// order of other memory operations, so don't use it to publish the
// pointed value to other goroutines.
func (x *Pointer[T]) StoreRelaxed(val *T) {
	storeReleasePointer(&x.v, unsafe.Pointer(val))
}

// Swap atomically stores new and returns the previous pointer. It is
// sequentially consistent.
func (x *Pointer[T]) Swap(new *T) (old *T) {
	return (*T)(atomic.SwapPointer(&x.v, unsafe.Pointer(new)))
}

// CompareAndSwap atomically replaces old with new and reports whether
// it did. It is sequentially consistent.
func (x *Pointer[T]) CompareAndSwap(old, new *T) (swapped bool) {
	return atomic.CompareAndSwapPointer(&x.v, unsafe.Pointer(old), unsafe.Pointer(new))
}
