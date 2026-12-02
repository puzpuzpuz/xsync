package xsync

import "runtime"

const (
	EntriesPerMapBucket           = entriesPerMapBucket
	MapLoadFactor                 = mapLoadFactor
	DefaultMinMapTableLen         = defaultMinMapTableLen
	DefaultMinMapTableCap         = defaultMinMapTableLen * entriesPerMapBucket
	MaxMapCounterLen              = maxMapCounterLen
	MpmcQueueMaxRequestedCapacity = mpmcQueueMaxRequestedCapacity
)

type (
	BucketPadded = bucketPadded
)

func EnableAssertions() {
	assertionsEnabled = true
}

func DisableAssertions() {
	assertionsEnabled = false
}

func Cheaprand() uint32 {
	return runtime_cheaprand()
}

func Broadcast(b uint8) uint64 {
	return broadcast(b)
}

func FirstMarkedByteIndex(w uint64) int {
	return firstMarkedByteIndex(w)
}

func MarkZeroBytes(w uint64) uint64 {
	return markZeroBytes(w)
}

func SetByte(w uint64, b uint8, idx int) uint64 {
	return setByte(w, b, idx)
}

func NextPowOf2(v uint64) uint64 {
	return nextPowOf2(v)
}

func HashUint64(seed, v uint64) uint64 {
	return hashUint64(seed, v)
}

// MapResizing reports whether a grow, shrink or clear of m is in progress.
func MapResizing[K comparable, V any](m *Map[K, V]) bool {
	return resizeSeq(m.resizeCtl.Load())&1 == 1
}

// MapTable is a hash table of a Map.
type MapTable[K comparable, V any] = mapTable[K, V]

// MapCurrentTable returns the current hash table of m.
func MapCurrentTable[K comparable, V any](m *Map[K, V]) *MapTable[K, V] {
	return m.table.Load()
}

// MapGrow asks m to grow, like a writer that found table over the grow
// threshold does.
func MapGrow[K comparable, V any](m *Map[K, V], table *MapTable[K, V]) {
	m.resize(table, mapGrowHint)
}

// MapStartResize starts a resize of m like resize does, but doesn't allocate
// or publish a next table. Pass the returned seq to the functions below to
// continue or end the resize. m must not be resizing.
func MapStartResize[K comparable, V any](m *Map[K, V]) (seq uint64) {
	seq = resizeSeq(m.resizeCtl.Load())
	if !m.resizeCtl.CompareAndSwap(resizeCtl(seq, 0), resizeCtl(seq+1, 0)) {
		panic("map is resizing")
	}
	return seq
}

// MapPublishGrowTable publishes the next table for a resize started with
// MapStartResize, so that waiting goroutines copy the entries to it. The next
// table is twice as large as the current one.
func MapPublishGrowTable[K comparable, V any](m *Map[K, V]) {
	table := m.table.Load()
	m.publishNextTable(newMapTable[K, V](len(table.buckets)<<1, table.seed))
}

// MapEndResize ends a resize started with MapStartResize. If a next table was
// published, it replaces the current table, so all entries must have been
// copied to it.
func MapEndResize[K comparable, V any](m *Map[K, V], seq uint64) {
	for resizeHelpers(m.resizeCtl.Load()) != 0 {
		runtime.Gosched()
	}
	if nextTable := m.nextTable.Load(); nextTable != nil {
		m.table.Store(nextTable)
		m.nextTable.Store(nil)
	}
	// Same as the end of resize: a helper may register after the wait
	// above, so wait for it to back off instead of overwriting resizeCtl.
	m.resizeMu.Lock()
	for !m.resizeCtl.CompareAndSwap(resizeCtl(seq+1, 0), resizeCtl(seq+2, 0)) {
		runtime.Gosched()
	}
	m.resizeCond.Broadcast()
	m.resizeMu.Unlock()
}
