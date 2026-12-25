package xsync

import "hash/maphash"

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

// MapBucketIndex returns the root bucket index of key in m's current table.
func MapBucketIndex[K comparable, V any](m *Map[K, V], key K) uint64 {
	table := m.table.Load()
	var hash uint64
	if m.intKey {
		hash = hashUint64(table.intSeed, toUint64(key))
	} else {
		hash = maphash.Comparable(table.seed, key)
	}
	return uint64(len(table.buckets)-1) & h1(hash)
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
// threshold does. It returns what resize returned.
func MapGrow[K comparable, V any](m *Map[K, V], table *MapTable[K, V]) bool {
	return m.resize(table, mapGrowHint)
}

// MapGrowSlow is MapGrow without the fast path checks of resize. With a table
// that is no longer current, it acts like a MapGrow call that passed those
// checks just before the table was replaced.
func MapGrowSlow[K comparable, V any](m *Map[K, V], table *MapTable[K, V]) bool {
	return m.resizeSlow(table, mapGrowHint)
}

// MapClearSlow starts a clear with the table observed by the caller.
func MapClearSlow[K comparable, V any](m *Map[K, V], table *MapTable[K, V]) bool {
	return m.resizeSlow(table, mapClearHint)
}

// MapStartResize starts a resize of m like resize does, but doesn't allocate
// or publish a next table. Pass the returned seq to MapEndResize or MapEndClear
// to end the resize. m must not be resizing.
func MapStartResize[K comparable, V any](m *Map[K, V]) (seq uint64) {
	seq = resizeSeq(m.resizeCtl.Load())
	if seq&1 == 1 || !m.resizeCtl.CompareAndSwap(resizeCtl(seq, 0), resizeCtl(seq+1, 0)) {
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
// copied to it. Unlike Clear, it doesn't yield to the goroutines it wakes up,
// so the caller can start another resize before they run.
func MapEndResize[K comparable, V any](m *Map[K, V], seq uint64) {
	newTable := m.nextTable.Load()
	if newTable == nil {
		newTable = m.table.Load()
	}
	m.endResize(seq, newTable)
}

// MapEndClear finishes a resize started by MapStartResize as a clear and
// returns the empty table it installed.
func MapEndClear[K comparable, V any](m *Map[K, V], seq uint64) *MapTable[K, V] {
	table := newMapTable[K, V](m.minTableLen, maphash.MakeSeed())
	m.endResize(seq, table)
	return table
}
