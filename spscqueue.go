package xsync

import (
	"sync/atomic"
)

// Deprecated: use [SPSCQueue].
type SPSCQueueOf[I any] = SPSCQueue[I]

// A SPSCQueue is a bounded single-producer single-consumer concurrent
// queue. This means that not more than a single goroutine must be
// publishing items to the queue while not more than a single goroutine
// must be consuming those items.
//
// SPSCQueue instances must be created with NewSPSCQueue function.
// A SPSCQueue must not be copied after first use.
//
// The queue has no blocking operations: TryEnqueue fails only if
// the queue is full and TryDequeue fails only if it is empty. Retry
// a failed call later, backing off between the attempts.
//
// Based on the data structure from the following article:
// https://rigtorp.se/ringbuffer/
type SPSCQueue[I any] struct {
	cap  uint64
	pidx uint64
	// Padding to prevent false sharing.
	_          [cacheLineSize - 8]byte
	pcachedIdx uint64
	_          [cacheLineSize - 8]byte
	cidx       uint64
	_          [cacheLineSize - 8]byte
	ccachedIdx uint64
	_          [cacheLineSize - 8]byte
	items      []I
	// Read-only, like items.
	acqRel bool
}

// Deprecated: use [NewSPSCQueue].
func NewSPSCQueueOf[I any](capacity int) *SPSCQueue[I] {
	return NewSPSCQueue[I](capacity)
}

// NewSPSCQueue creates a new SPSCQueue instance with the given
// capacity. Unlike in MPMCQueue, the capacity is not rounded up.
// It panics if the capacity is not positive.
func NewSPSCQueue[I any](capacity int) *SPSCQueue[I] {
	if capacity < 1 {
		panic("capacity must be positive number")
	}
	return &SPSCQueue[I]{
		cap:   uint64(capacity + 1),
		items: make([]I, capacity+1),
	}
}

// NewSPSCQueueAcqRel creates a new SPSCQueue instance with the given
// capacity, just like NewSPSCQueue does, but the queue operations use
// acquire/release memory ordering instead of the sequentially consistent
// one. This makes the queue faster on amd64, where it avoids a full
// memory barrier in each successful operation. On other platforms, there
// is no difference at the moment.
//
// Everything written before an item was enqueued is still visible to the
// goroutine that dequeues it. However, TryEnqueue and TryDequeue may
// return before their effect is visible to the other goroutine, even if
// the caller goes on to load other variables. For example, this way to
// wake up a sleeping consumer works with NewSPSCQueue, but may lose
// wakeups with NewSPSCQueueAcqRel:
//
//	// producer                    // consumer
//	q.TryEnqueue(item)             sleeping.Store(true)
//	if sleeping.Load() {           if _, ok := q.TryDequeue(); !ok {
//		wakeUp()                       sleep()
//	}                              }
//
// Use NewSPSCQueue if you need this or if you are not sure. Polling the
// queue in a loop is fine with both.
func NewSPSCQueueAcqRel[I any](capacity int) *SPSCQueue[I] {
	q := NewSPSCQueue[I](capacity)
	q.acqRel = true
	return q
}

// TryEnqueue and TryDequeue are written in a way that keeps them within
// the inlining budget of the compiler.

// TryEnqueue inserts the given item into the queue. Does not block
// and returns immediately. The result indicates that the queue isn't
// full and the item was inserted.
func (q *SPSCQueue[I]) TryEnqueue(item I) bool {
	// relaxed memory order would be enough here
	idx := atomic.LoadUint64(&q.pidx)
	next_idx := idx + 1
	if next_idx == q.cap {
		next_idx = 0
	}
	if next_idx == q.ccachedIdx {
		q.ccachedIdx = atomic.LoadUint64(&q.cidx)
		if next_idx == q.ccachedIdx {
			return false
		}
	}
	q.items[idx] = item
	if q.acqRel {
		storeReleaseUint64(&q.pidx, next_idx)
	} else {
		atomic.StoreUint64(&q.pidx, next_idx)
	}
	return true
}

// TryDequeue retrieves and removes the item from the head of the
// queue. Does not block and returns immediately. The ok result
// indicates that the queue isn't empty and an item was retrieved.
func (q *SPSCQueue[I]) TryDequeue() (item I, ok bool) {
	// relaxed memory order would be enough here
	idx := atomic.LoadUint64(&q.cidx)
	if idx == q.pcachedIdx {
		q.pcachedIdx = atomic.LoadUint64(&q.pidx)
		if idx == q.pcachedIdx {
			return
		}
	}
	// item is a zero value here, so this also clears the slot.
	item, q.items[idx] = q.items[idx], item
	idx++
	if idx == q.cap {
		idx = 0
	}
	if q.acqRel {
		storeReleaseUint64(&q.cidx, idx)
	} else {
		atomic.StoreUint64(&q.cidx, idx)
	}
	return item, true
}
