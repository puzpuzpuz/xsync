package xsync_test

import (
	"math"
	"math/rand"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	. "github.com/puzpuzpuz/xsync/v4"
)

const (
	// number of entries to use in benchmarks
	benchmarkNumEntries = 1_000
	// key prefix used in benchmarks
	benchmarkKeyPrefix = "what_a_looooooooooooooooooooooong_key_prefix_"
)

type point struct {
	x int32
	y int32
}

type integerKey interface {
	int | int8 | int16 | int32 | int64 |
		uint | uint8 | uint16 | uint32 | uint64 | uintptr
}

var benchmarkCases = []struct {
	name           string
	readPercentage int
}{
	{"reads=100%", 100}, // 100% loads,    0% stores,    0% deletes
	{"reads=99%", 99},   //  99% loads,  0.5% stores,  0.5% deletes
	{"reads=90%", 90},   //  90% loads,    5% stores,    5% deletes
	{"reads=75%", 75},   //  75% loads, 12.5% stores, 12.5% deletes
}

var benchmarkKeys []string

func init() {
	benchmarkKeys = make([]string, benchmarkNumEntries)
	for i := range benchmarkNumEntries {
		benchmarkKeys[i] = benchmarkKeyPrefix + strconv.Itoa(i)
	}
}

func runParallel(b *testing.B, benchFn func(pb *testing.PB)) {
	b.ResetTimer()
	start := time.Now()
	b.RunParallel(benchFn)
	opsPerSec := float64(b.N) / float64(time.Since(start).Seconds())
	b.ReportMetric(opsPerSec, "ops/s")
}

const testPanicVal = "at the disco"

func expectPanic(t *testing.T, fn func()) {
	t.Helper()
	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		fn()
	}()
	if recovered != testPanicVal {
		t.Fatalf("recovered %v, expected %q", recovered, testPanicVal)
	}
}

func expectGoexit(t *testing.T, fn func()) {
	t.Helper()
	exited := make(chan bool, 1)
	go func() {
		returned := false
		defer func() {
			exited <- !returned
		}()
		fn()
		returned = true
	}()
	select {
	case didGoexit := <-exited:
		if !didGoexit {
			t.Fatal("callback did not exit via runtime.Goexit")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for runtime.Goexit goroutine")
	}
}

func TestMap_BucketStructSize(t *testing.T) {
	size := unsafe.Sizeof(BucketPadded{})
	if size != 64 {
		t.Fatalf("size of 64B (one cache line) is expected, got: %d", size)
	}
	size = unsafe.Sizeof(BucketPadded{})
	if size != 64 {
		t.Fatalf("size of 64B (one cache line) is expected, got: %d", size)
	}
}

func TestMap_MissingEntry(t *testing.T) {
	m := NewMap[string, string]()
	v, ok := m.Load("foo")
	if ok {
		t.Fatalf("value was not expected: %v", v)
	}
	if deleted, loaded := m.LoadAndDelete("foo"); loaded {
		t.Fatalf("value was not expected %v", deleted)
	}
	if actual, loaded := m.LoadOrStore("foo", "bar"); loaded {
		t.Fatalf("value was not expected %v", actual)
	}
}

func TestMap_EmptyStringKey(t *testing.T) {
	m := NewMap[string, string]()
	m.Store("", "foobar")
	v, ok := m.Load("")
	if !ok {
		t.Fatal("value was expected")
	}
	if v != "foobar" {
		t.Fatalf("value does not match: %v", v)
	}
}

// TestMapHashUint64_NoDifferentialBias verifies that hashUint64 does
// not exhibit seed-independent differential bias for XOR deltas
// (see https://github.com/puzpuzpuz/xsync/issues/192).
func TestMapHashUint64_NoDifferentialBias(t *testing.T) {
	const (
		nBuckets  = 256
		mask      = nBuckets - 1
		nTrials   = 100_000
		threshold = 3.0
	)
	expected := float64(nTrials) / float64(nBuckets)

	// Deltas from the issue report.
	issueDeltas := []uint64{
		0x0000015000000000,
		0x0000004F00000000,
		0x000000A300000000,
		0x00000D0000000000,
	}
	// Structured deltas across various shift amounts.
	var shiftedDeltas []uint64
	for _, shift := range []uint{0, 8, 16, 24, 32, 40, 48} {
		for k := uint64(1); k <= 64; k++ {
			shiftedDeltas = append(shiftedDeltas, k<<shift)
		}
	}
	// Single-bit and two-bit (Hamming distance 1-2) deltas.
	var hammingDeltas []uint64
	for b := 0; b < 64; b++ {
		hammingDeltas = append(hammingDeltas, 1<<b)
	}
	for b1 := 0; b1 < 64; b1 += 4 {
		for b2 := b1 + 1; b2 < 64; b2 += 4 {
			hammingDeltas = append(hammingDeltas, (1<<b1)|(1<<b2))
		}
	}

	allDeltas := make([]uint64, 0, len(issueDeltas)+len(shiftedDeltas)+len(hammingDeltas))
	allDeltas = append(allDeltas, issueDeltas...)
	allDeltas = append(allDeltas, shiftedDeltas...)
	allDeltas = append(allDeltas, hammingDeltas...)

	seeds := []uint64{0, 42, 0xDEADBEEF}
	for _, seed := range seeds {
		for _, delta := range allDeltas {
			if delta == 0 {
				continue
			}
			collisions := 0
			for i := 0; i < nTrials; i++ {
				v := uint64(i) * 0x9E3779B97F4A7C15 // spread values
				h1 := HashUint64(seed, v)
				h2 := HashUint64(seed, v^delta)
				if (h1 & mask) == (h2 & mask) {
					collisions++
				}
			}
			ratio := float64(collisions) / expected
			if ratio > threshold {
				t.Errorf("seed=0x%x delta=0x%x: got %.2fx expected collision rate (threshold=%.1fx)",
					seed, delta, ratio, threshold)
			}
		}
	}
}

func TestMapStore_NilValue(t *testing.T) {
	m := NewMap[string, *struct{}]()
	m.Store("foo", nil)
	v, ok := m.Load("foo")
	if !ok {
		t.Fatal("nil value was expected")
	}
	if v != nil {
		t.Fatalf("value was not nil: %v", v)
	}
}

func TestMapLoadOrStore_NilValue(t *testing.T) {
	m := NewMap[string, *struct{}]()
	m.LoadOrStore("foo", nil)
	v, loaded := m.LoadOrStore("foo", nil)
	if !loaded {
		t.Fatal("nil value was expected")
	}
	if v != nil {
		t.Fatalf("value was not nil: %v", v)
	}
}

func TestMapLoadOrStore_NonNilValue(t *testing.T) {
	type foo struct{}
	m := NewMap[string, *foo]()
	newv := &foo{}
	v, loaded := m.LoadOrStore("foo", newv)
	if loaded {
		t.Fatal("no value was expected")
	}
	if v != newv {
		t.Fatalf("value does not match: %v", v)
	}
	newv2 := &foo{}
	v, loaded = m.LoadOrStore("foo", newv2)
	if !loaded {
		t.Fatal("value was expected")
	}
	if v != newv {
		t.Fatalf("value does not match: %v", v)
	}
}

func TestMapLoadAndStore_NilValue(t *testing.T) {
	m := NewMap[string, *struct{}]()
	m.LoadAndStore("foo", nil)
	v, loaded := m.LoadAndStore("foo", nil)
	if !loaded {
		t.Fatal("nil value was expected")
	}
	if v != nil {
		t.Fatalf("value was not nil: %v", v)
	}
	v, loaded = m.Load("foo")
	if !loaded {
		t.Fatal("nil value was expected")
	}
	if v != nil {
		t.Fatalf("value was not nil: %v", v)
	}
}

func TestMapLoadAndStore_NonNilValue(t *testing.T) {
	m := NewMap[string, int]()
	v1 := 1
	v, loaded := m.LoadAndStore("foo", v1)
	if loaded {
		t.Fatal("no value was expected")
	}
	if v != v1 {
		t.Fatalf("value does not match: %v", v)
	}
	v2 := 2
	v, loaded = m.LoadAndStore("foo", v2)
	if !loaded {
		t.Fatal("value was expected")
	}
	if v != v1 {
		t.Fatalf("value does not match: %v", v)
	}
	v, loaded = m.Load("foo")
	if !loaded {
		t.Fatal("value was expected")
	}
	if v != v2 {
		t.Fatalf("value does not match: %v", v)
	}
}

func TestMapAll(t *testing.T) {
	m := NewMap[string, int]()
	for range m.All() {
		t.Fatal("got an iteration on empty map")
	}

	for i := range 1000 {
		m.Store(strconv.Itoa(i), i)
	}

	iters := 0
	met := make(map[string]int)
	for key, value := range m.All() {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value for iteration %d: %v/%v", iters, key, value)
			break
		}
		met[key] += 1
		iters++
	}

	if iters != 1000 {
		t.Fatalf("got unexpected number of iterations: %d", iters)
	}
	for i := range 1000 {
		if c := met[strconv.Itoa(i)]; c != 1 {
			t.Fatalf("range did not iterate correctly over %d: %d", i, c)
		}
	}
}

func TestMapAll_Break(t *testing.T) {
	m := NewMap[string, int]()
	for i := range 100 {
		m.Store(strconv.Itoa(i), i)
	}

	iters := 0
	for range m.All() {
		iters++

		if iters == 50 {
			break
		}
	}

	if iters != 50 {
		t.Fatalf("got unexpected number of iterations: %d", iters)
	}
}

func TestMapAll_NestedDelete(t *testing.T) {
	const numEntries = 256
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}

	for key := range m.All() {
		m.Delete(key)
	}

	for i := range numEntries {
		if _, ok := m.Load(strconv.Itoa(i)); ok {
			t.Fatalf("value found for %d", i)
		}
	}
}

func TestMapRange(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	iters := 0
	met := make(map[string]int)
	m.Range(func(key string, value int) bool {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value for iteration %d: %v/%v", iters, key, value)
			return false
		}
		met[key] += 1
		iters++
		return true
	})
	if iters != numEntries {
		t.Fatalf("got unexpected number of iterations: %d", iters)
	}
	for i := range numEntries {
		if c := met[strconv.Itoa(i)]; c != 1 {
			t.Fatalf("range did not iterate correctly over %d: %d", i, c)
		}
	}
}

func TestMapRange_FalseReturned(t *testing.T) {
	m := NewMap[string, int]()
	for i := range 100 {
		m.Store(strconv.Itoa(i), i)
	}
	iters := 0
	m.Range(func(key string, value int) bool {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value for iteration %d: %v/%v", iters, key, value)
		}
		iters++
		return iters != 13
	})
	if iters != 13 {
		t.Fatalf("got unexpected number of iterations: %d", iters)
	}
}

func TestMapRange_NestedDelete(t *testing.T) {
	const numEntries = 256
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	m.Range(func(key string, value int) bool {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value: %v/%v", key, value)
		}
		m.Delete(key)
		return true
	})
	for i := range numEntries {
		if _, ok := m.Load(strconv.Itoa(i)); ok {
			t.Fatalf("value found for %d", i)
		}
	}
}

func TestMapRangeRelaxed(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	iters := 0
	met := make(map[string]int)
	m.RangeRelaxed(func(key string, value int) bool {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value for iteration %d: %v/%v", iters, key, value)
			return false
		}
		met[key] += 1
		iters++
		return true
	})
	if iters != numEntries {
		t.Fatalf("got unexpected number of iterations: %d", iters)
	}
	for i := range numEntries {
		if c := met[strconv.Itoa(i)]; c != 1 {
			t.Fatalf("range did not iterate correctly over %d: %d", i, c)
		}
	}
}

func TestMapRangeRelaxed_FalseReturned(t *testing.T) {
	m := NewMap[string, int]()
	for i := range 100 {
		m.Store(strconv.Itoa(i), i)
	}
	iters := 0
	m.RangeRelaxed(func(key string, value int) bool {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value for iteration %d: %v/%v", iters, key, value)
		}
		iters++
		return iters != 13
	})
	if iters != 13 {
		t.Fatalf("got unexpected number of iterations: %d", iters)
	}
}

func TestMapRangeRelaxed_NestedDelete(t *testing.T) {
	const numEntries = 256
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	m.RangeRelaxed(func(key string, value int) bool {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value: %v/%v", key, value)
		}
		m.Delete(key)
		return true
	})
	for i := range numEntries {
		if _, ok := m.Load(strconv.Itoa(i)); ok {
			t.Fatalf("value found for %d", i)
		}
	}
}

func TestMapAllRelaxed(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	iters := 0
	met := make(map[string]int)
	for key, value := range m.AllRelaxed() {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value for iteration %d: %v/%v", iters, key, value)
		}
		met[key] += 1
		iters++
	}
	if iters != numEntries {
		t.Fatalf("got unexpected number of iterations: %d", iters)
	}
	for i := range numEntries {
		if c := met[strconv.Itoa(i)]; c != 1 {
			t.Fatalf("all did not iterate correctly over %d: %d", i, c)
		}
	}
}

func TestMapDeleteMatching(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	// Delete even values.
	deleted := m.DeleteMatching(func(key string, value int) (del, stop bool) {
		return value%2 == 0, false
	})
	if deleted != numEntries/2 {
		t.Fatalf("expected %d deleted, got %d", numEntries/2, deleted)
	}
	if m.Size() != numEntries/2 {
		t.Fatalf("expected size %d, got %d", numEntries/2, m.Size())
	}
	// Verify only odd values remain.
	for i := range numEntries {
		_, ok := m.Load(strconv.Itoa(i))
		if i%2 == 0 && ok {
			t.Fatalf("even value %d should have been deleted", i)
		}
		if i%2 != 0 && !ok {
			t.Fatalf("odd value %d should not have been deleted", i)
		}
	}
}

func TestMapDeleteMatching_Cancel(t *testing.T) {
	const numEntries = 100
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	// Delete entries and cancel after 10 deletions.
	callCount := 0
	deleted := m.DeleteMatching(func(key string, value int) (del, stop bool) {
		callCount++
		if callCount == 10 {
			return true, true // delete this one and cancel
		}
		return true, false
	})
	if deleted != 10 {
		t.Fatalf("expected 10 deleted, got %d", deleted)
	}
	if callCount != 10 {
		t.Fatalf("expected f to be called 10 times, got %d", callCount)
	}
	if m.Size() != numEntries-10 {
		t.Fatalf("expected size %d, got %d", numEntries-10, m.Size())
	}
}

func TestMapDeleteMatching_EmptyMap(t *testing.T) {
	m := NewMap[string, int]()
	callCount := 0
	deleted := m.DeleteMatching(func(key string, value int) (del, stop bool) {
		callCount++
		return false, false
	})
	if deleted != 0 {
		t.Fatalf("expected 0 deleted on empty map, got %d", deleted)
	}
	if callCount != 0 {
		t.Fatalf("expected f to be called 0 times, got %d", callCount)
	}
}

func TestMapDeleteMatching_NoDeletions(t *testing.T) {
	const numEntries = 100
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	callCount := 0
	deleted := m.DeleteMatching(func(key string, value int) (del, stop bool) {
		callCount++
		return false, false // never delete
	})
	if deleted != 0 {
		t.Fatalf("expected 0 deleted, got %d", deleted)
	}
	if callCount != numEntries {
		t.Fatalf("expected f to be called %d times, got %d", numEntries, callCount)
	}
	if m.Size() != numEntries {
		t.Fatalf("expected size %d, got %d", numEntries, m.Size())
	}
}

func TestMapDeleteMatching_AllDeleted(t *testing.T) {
	const numEntries = 256
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	deleted := m.DeleteMatching(func(key string, value int) (del, stop bool) {
		return true, false // delete all
	})
	if deleted != numEntries {
		t.Fatalf("expected %d deleted, got %d", numEntries, deleted)
	}
	if m.Size() != 0 {
		t.Fatalf("expected size 0, got %d", m.Size())
	}
}

func testParallelRangeRelaxed(t *testing.T, numGoroutines int) {
	const numEntries = 10000
	const numIterations = 50

	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}

	var wg sync.WaitGroup
	var totalIterations atomic.Int64

	// Launch goroutines that iterate using RangeRelaxed.
	for range max(1, numGoroutines/2) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range numIterations {
				m.RangeRelaxed(func(key int, value int) bool {
					if key != value {
						t.Errorf("key %d != value %d", key, value)
					}
					totalIterations.Add(1)
					return true
				})
			}
		}()
	}

	// Launch goroutines that modify the map.
	for range max(1, numGoroutines/2) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range numIterations {
				for i := range numEntries {
					m.Store(i, i)
					if i%10 == 0 {
						m.Delete(i)
						m.Store(i, i)
					}
				}
			}
		}()
	}

	wg.Wait()

	if totalIterations.Load() == 0 {
		t.Error("expected some iterations to occur")
	}
}

func TestMapParallelRangeRelaxed(t *testing.T) {
	testParallelRangeRelaxed(t, 1)
	testParallelRangeRelaxed(t, 2)
	testParallelRangeRelaxed(t, runtime.GOMAXPROCS(0))
	testParallelRangeRelaxed(t, 100)
}

func testParallelDeleteMatching(t *testing.T, numGoroutines int) {
	const numEntries = 10000
	const numIterations = 50

	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}

	var wg sync.WaitGroup
	var totalDeleted atomic.Int64

	// Launch goroutines that delete even numbers.
	for range max(1, numGoroutines/2) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range numIterations {
				deleted := m.DeleteMatching(func(key int, value int) (del, stop bool) {
					return key%2 == 0, false
				})
				totalDeleted.Add(int64(deleted))
			}
		}()
	}

	// Launch goroutines that re-add entries.
	for range max(1, numGoroutines/2) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range numIterations {
				for i := range numEntries {
					m.Store(i, i)
				}
			}
		}()
	}

	wg.Wait()

	// Verify map is in consistent state.
	size := m.Size()
	rangeCount := 0
	m.Range(func(key int, value int) bool {
		if key != value {
			t.Errorf("key %d != value %d", key, value)
		}
		rangeCount++
		return true
	})
	if size != rangeCount {
		t.Errorf("size %d != range count %d", size, rangeCount)
	}
	if totalDeleted.Load() == 0 {
		t.Error("expected some deletions to occur")
	}
}

func TestMapParallelDeleteMatching(t *testing.T) {
	testParallelDeleteMatching(t, 1)
	testParallelDeleteMatching(t, 2)
	testParallelDeleteMatching(t, runtime.GOMAXPROCS(0))
	testParallelDeleteMatching(t, 100)
}

func TestMapDeleteMatching_ConcurrentResize(t *testing.T) {
	// This test attempts to cover the resize paths in DeleteMatching:
	// 1. Resize in progress during DeleteMatching iteration
	// 2. Table changed (resize completed) during DeleteMatching iteration
	const numIterations = 1000
	const numEntries = 100

	for iter := range numIterations {
		// Start with minimal size to maximize resize frequency
		m := NewMap[int, int]()
		// Pre-fill just enough to have entries
		for i := range numEntries {
			m.Store(i, i)
		}

		var wg sync.WaitGroup
		start := make(chan struct{})

		// Goroutines that trigger resize by adding many new entries
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := numEntries; i < numEntries*10; i++ {
					m.Store(i, i)
				}
			}()
		}

		// Goroutines that call DeleteMatching repeatedly during resize
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range 10 {
					m.DeleteMatching(func(key int, value int) (del, stop bool) {
						return key%5 == 0, false
					})
				}
			}()
		}

		// Start all goroutines simultaneously
		close(start)
		wg.Wait()

		// Verify map consistency
		size := m.Size()
		rangeCount := 0
		m.Range(func(key int, value int) bool {
			rangeCount++
			return true
		})
		if size != rangeCount {
			t.Errorf("iteration %d: size %d != range count %d", iter, size, rangeCount)
		}
	}
}

func testMapStoreKeys[K integerKey](t *testing.T, numEntries int) {
	t.Helper()
	m := NewMap[K, K]()
	for i := range numEntries {
		m.Store(K(i), K(i))
	}
	for i := range numEntries {
		v, ok := m.Load(K(i))
		if !ok {
			t.Fatalf("value not found for %d", i)
		}
		if v != K(i) {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
}

func TestMapStore_TypedKeys(t *testing.T) {
	const n = 128
	t.Run("int", func(t *testing.T) { testMapStoreKeys[int](t, n) })
	t.Run("uint", func(t *testing.T) { testMapStoreKeys[uint](t, n) })
	t.Run("int8", func(t *testing.T) { testMapStoreKeys[int8](t, n) })
	t.Run("uint8", func(t *testing.T) { testMapStoreKeys[uint8](t, n) })
	t.Run("int16", func(t *testing.T) { testMapStoreKeys[int16](t, n) })
	t.Run("uint16", func(t *testing.T) { testMapStoreKeys[uint16](t, n) })
	t.Run("int32", func(t *testing.T) { testMapStoreKeys[int32](t, n) })
	t.Run("uint32", func(t *testing.T) { testMapStoreKeys[uint32](t, n) })
	t.Run("int64", func(t *testing.T) { testMapStoreKeys[int64](t, n) })
	t.Run("uint64", func(t *testing.T) { testMapStoreKeys[uint64](t, n) })
	t.Run("uintptr", func(t *testing.T) { testMapStoreKeys[uintptr](t, n) })
	t.Run("string", func(t *testing.T) {
		m := NewMap[string, int]()
		for i := range n {
			m.Store(strconv.Itoa(i), i)
		}
		for i := range n {
			v, ok := m.Load(strconv.Itoa(i))
			if !ok {
				t.Fatalf("value not found for %d", i)
			}
			if v != i {
				t.Fatalf("values do not match for %d: %v", i, v)
			}
		}
	})
	t.Run("struct_intValues", func(t *testing.T) {
		m := NewMap[point, int]()
		for i := range n {
			m.Store(point{int32(i), -int32(i)}, i)
		}
		for i := range n {
			v, ok := m.Load(point{int32(i), -int32(i)})
			if !ok {
				t.Fatalf("value not found for %d", i)
			}
			if v != i {
				t.Fatalf("values do not match for %d: %v", i, v)
			}
		}
	})
	t.Run("struct_structValues", func(t *testing.T) {
		m := NewMap[point, point]()
		for i := range n {
			m.Store(point{int32(i), -int32(i)}, point{-int32(i), int32(i)})
		}
		for i := range n {
			v, ok := m.Load(point{int32(i), -int32(i)})
			if !ok {
				t.Fatalf("value not found for %d", i)
			}
			if v.x != -int32(i) {
				t.Fatalf("x value does not match for %d: %v", i, v)
			}
			if v.y != int32(i) {
				t.Fatalf("y value does not match for %d: %v", i, v)
			}
		}
	})
}

func TestMapLoadOrStore(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	for i := range numEntries {
		if _, loaded := m.LoadOrStore(strconv.Itoa(i), i); !loaded {
			t.Fatalf("value not found for %d", i)
		}
	}
}

func TestMapLoadOrCompute(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		v, loaded := m.LoadOrCompute(strconv.Itoa(i), func() (newValue int, cancel bool) {
			return i, true
		})
		if loaded {
			t.Fatalf("value not computed for %d", i)
		}
		if v != 0 {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
	if m.Size() != 0 {
		t.Fatalf("zero map size expected: %d", m.Size())
	}
	for i := range numEntries {
		v, loaded := m.LoadOrCompute(strconv.Itoa(i), func() (newValue int, cancel bool) {
			return i, false
		})
		if loaded {
			t.Fatalf("value not computed for %d", i)
		}
		if v != i {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
	for i := range numEntries {
		v, loaded := m.LoadOrCompute(strconv.Itoa(i), func() (newValue int, cancel bool) {
			t.Fatalf("value func invoked")
			return newValue, false
		})
		if !loaded {
			t.Fatalf("value not loaded for %d", i)
		}
		if v != i {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
}

func TestMapLoadOrCompute_FunctionCalledOnce(t *testing.T) {
	m := NewMap[int, int]()
	for i := 0; i < 100; {
		m.LoadOrCompute(i, func() (newValue int, cancel bool) {
			newValue, i = i, i+1
			return newValue, false
		})
	}
	m.Range(func(k, v int) bool {
		if k != v {
			t.Fatalf("%dth key is not equal to value %d", k, v)
		}
		return true
	})
}

func TestMapLoadOrCompute_ExistingKey(t *testing.T) {
	m := NewMap[string, int]()
	m.Store("key", 42)
	v, loaded := m.LoadOrCompute("key", func() (int, bool) {
		t.Fatal("value func should not be called for existing key")
		return 100, false
	})
	if !loaded {
		t.Fatal("expected loaded to be true")
	}
	if v != 42 {
		t.Fatalf("expected value 42, got %d", v)
	}
}

func TestMapLoadOrCompute_ConcurrentExistingKey(t *testing.T) {
	// This test attempts to cover the race condition where:
	// 1. LoadOrCompute's fast path doesn't find the key
	// 2. Another goroutine inserts the key
	// 3. LoadOrCompute acquires the lock and finds the key
	const numIters = 10000
	for range numIters {
		m := NewMap[int, int]()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			m.Store(1, 42)
		}()
		var gotV int
		var loaded bool
		go func() {
			defer wg.Done()
			gotV, loaded = m.LoadOrCompute(1, func() (int, bool) {
				return 100, false
			})
		}()
		wg.Wait()
		switch gotV {
		case 42:
			if !loaded {
				t.Fatalf("expected loaded=true when existing value 42 is returned")
			}
		case 100:
			if loaded {
				t.Fatalf("expected loaded=false when computed value 100 is returned")
			}
		default:
			t.Fatalf("unexpected LoadOrCompute value: %d (loaded=%v)", gotV, loaded)
		}
		v, ok := m.Load(1)
		if !ok {
			t.Fatal("key should exist")
		}
		if v != 42 && v != 100 {
			t.Fatalf("unexpected value: %d", v)
		}
	}
}

func TestMapOfCompute(t *testing.T) {
	m := NewMap[string, int]()
	// Store a new value.
	v, ok := m.Compute("foobar", func(oldValue int, loaded bool) (newValue int, op ComputeOp) {
		if oldValue != 0 {
			t.Fatalf("oldValue should be 0 when computing a new value: %d", oldValue)
		}
		if loaded {
			t.Fatal("loaded should be false when computing a new value")
		}
		newValue = 42
		op = UpdateOp
		return
	})
	if v != 42 {
		t.Fatalf("v should be 42 when computing a new value: %d", v)
	}
	if !ok {
		t.Fatal("ok should be true when computing a new value")
	}
	// Update an existing value.
	v, ok = m.Compute("foobar", func(oldValue int, loaded bool) (newValue int, op ComputeOp) {
		if oldValue != 42 {
			t.Fatalf("oldValue should be 42 when updating the value: %d", oldValue)
		}
		if !loaded {
			t.Fatal("loaded should be true when updating the value")
		}
		newValue = oldValue + 42
		op = UpdateOp
		return
	})
	if v != 84 {
		t.Fatalf("v should be 84 when updating the value: %d", v)
	}
	if !ok {
		t.Fatal("ok should be true when updating the value")
	}
	// Check that NoOp doesn't update the value
	v, ok = m.Compute("foobar", func(oldValue int, loaded bool) (newValue int, op ComputeOp) {
		return 0, CancelOp
	})
	if v != 84 {
		t.Fatalf("v should be 84 after using NoOp: %d", v)
	}
	if !ok {
		t.Fatal("ok should be true when updating the value")
	}
	// Delete an existing value.
	v, ok = m.Compute("foobar", func(oldValue int, loaded bool) (newValue int, op ComputeOp) {
		if oldValue != 84 {
			t.Fatalf("oldValue should be 84 when deleting the value: %d", oldValue)
		}
		if !loaded {
			t.Fatal("loaded should be true when deleting the value")
		}
		op = DeleteOp
		return
	})
	if v != 84 {
		t.Fatalf("v should be 84 when deleting the value: %d", v)
	}
	if ok {
		t.Fatal("ok should be false when deleting the value")
	}
	// Try to delete a non-existing value. Notice different key.
	v, ok = m.Compute("barbaz", func(oldValue int, loaded bool) (newValue int, op ComputeOp) {
		if oldValue != 0 {
			t.Fatalf("oldValue should be 0 when trying to delete a non-existing value: %d", oldValue)
		}
		if loaded {
			t.Fatal("loaded should be false when trying to delete a non-existing value")
		}
		// We're returning a non-zero value, but the map should ignore it.
		newValue = 42
		op = DeleteOp
		return
	})
	if v != 0 {
		t.Fatalf("v should be 0 when trying to delete a non-existing value: %d", v)
	}
	if ok {
		t.Fatal("ok should be false when trying to delete a non-existing value")
	}
	// Try NoOp on a non-existing value
	v, ok = m.Compute("barbaz", func(oldValue int, loaded bool) (newValue int, op ComputeOp) {
		if oldValue != 0 {
			t.Fatalf("oldValue should be 0 when trying to delete a non-existing value: %d", oldValue)
		}
		if loaded {
			t.Fatal("loaded should be false when trying to delete a non-existing value")
		}
		// We're returning a non-zero value, but the map should ignore it.
		newValue = 42
		op = CancelOp
		return
	})
	if v != 0 {
		t.Fatalf("v should be 0 when trying to delete a non-existing value: %d", v)
	}
	if ok {
		t.Fatal("ok should be false when trying to delete a non-existing value")
	}
}

func TestMapCompute_CancelOpOnOverflowBucket(t *testing.T) {
	// This test covers the CancelOp path when inserting into a new overflow bucket.
	// We need to fill buckets completely so that a new key requires creating
	// an overflow bucket, then return CancelOp to abort the insertion.
	const numAttempts = 1000
	const sentinel = 999

	for attempt := range numAttempts {
		m := NewMap[int, int]()
		// Fill the map to create conditions where some bucket chains are full.
		// Insert entries - some will hash to the same bucket creating overflow.
		numEntries := 100 + (attempt % 100) // Vary the fill level
		for i := range numEntries {
			m.Store(i, i)
		}

		// Try Compute with CancelOp for new keys.
		baseKey := 10000 + attempt*1000
		for i := range 50 {
			key := baseKey + i
			v, ok := m.Compute(key, func(oldValue int, loaded bool) (newValue int, op ComputeOp) {
				if loaded {
					t.Fatal("key should not exist")
				}
				return sentinel, CancelOp
			})
			if ok {
				t.Fatalf("ok should be false when CancelOp is returned for new key")
			}
			// Both code paths should return zero value for CancelOp
			if v != 0 {
				t.Fatalf("expected zero value for CancelOp, got: %d", v)
			}
			// Verify the key was not inserted
			if _, exists := m.Load(key); exists {
				t.Fatalf("key %d should not exist after CancelOp", key)
			}
		}
	}
}

func TestMapCompute_InvalidOp(t *testing.T) {
	m := NewMap[string, int]()
	m.Store("foobar", 42)

	// An invalid op for an existing key must panic instead of
	// returning the new value as if it had been stored.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic for invalid ComputeOp on existing key")
			}
		}()
		m.Compute("foobar", func(oldValue int, loaded bool) (int, ComputeOp) {
			return 84, ComputeOp(42)
		})
	}()
	if v, ok := m.Load("foobar"); !ok || v != 42 {
		t.Fatalf("value should be unchanged after invalid op: %d, %v", v, ok)
	}

	// An invalid op for a missing key must panic instead of
	// silently inserting the value like UpdateOp.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic for invalid ComputeOp on missing key")
			}
		}()
		m.Compute("barbaz", func(oldValue int, loaded bool) (int, ComputeOp) {
			return 84, ComputeOp(-1)
		})
	}()
	if _, ok := m.Load("barbaz"); ok {
		t.Fatal("key should not exist after invalid op")
	}
	if size := m.Size(); size != 1 {
		t.Fatalf("size should be 1 after invalid ops: %d", size)
	}

	// The bucket lock must not be leaked by the panic: the map
	// remains usable for writes to the same keys.
	m.Store("foobar", 84)
	m.Store("barbaz", 84)
	if v, _ := m.Load("foobar"); v != 84 {
		t.Fatalf("map should remain usable after invalid op panic: %d", v)
	}
}

func TestMapComputeRange_InvalidOp(t *testing.T) {
	m := NewMap[string, int]()
	m.Store("foobar", 42)

	// An invalid op for an existing key must panic instead of
	// being ignored as if CancelOp were returned.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic for invalid ComputeOp")
			}
		}()
		m.ComputeRange(func(key string, value int) (int, ComputeOp) {
			return 84, ComputeOp(42)
		})
	}()
	if v, ok := m.Load("foobar"); !ok || v != 42 {
		t.Fatalf("value should be unchanged after invalid op: %d, %v", v, ok)
	}
	if size := m.Size(); size != 1 {
		t.Fatalf("size should be 1 after invalid op: %d", size)
	}

	// The bucket lock must not be leaked by the panic: the map
	// remains usable for writes to the same key.
	m.Store("foobar", 84)
	if v, ok := m.Load("foobar"); !ok || v != 84 {
		t.Fatalf("map should remain usable after invalid op panic: %d, %v", v, ok)
	}
}

func TestMapComputeRange_EmptyMap(t *testing.T) {
	m := NewMap[string, int]()
	calls := 0
	m.ComputeRange(func(key string, value int) (int, ComputeOp) {
		calls++
		return value, CancelOp
	})
	if calls != 0 {
		t.Fatalf("expected f not to be called, got %d calls", calls)
	}
	if size := m.Size(); size != 0 {
		t.Fatalf("expected size 0, got %d", size)
	}
}

func TestMapComputeRange_CancelOp(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	calls := 0
	m.ComputeRange(func(key string, value int) (int, ComputeOp) {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value: %v/%v", key, value)
		}
		calls++
		return value + 1, CancelOp
	})
	if calls != numEntries {
		t.Fatalf("expected %d calls, got %d", numEntries, calls)
	}
	if size := m.Size(); size != numEntries {
		t.Fatalf("expected size %d, got %d", numEntries, size)
	}
	for i := range numEntries {
		v, ok := m.Load(strconv.Itoa(i))
		if !ok || v != i {
			t.Fatalf("expected (%d, true), got (%d, %v) for %d", i, v, ok, i)
		}
	}
}

func TestMapComputeRange_StopOpStopsWithinBucket(t *testing.T) {
	// Stop in an overflow bucket after emptying the root and deleting
	// a further entry in the same bucket chain.
	const deleteCount = EntriesPerMapBucket + 1
	m := NewMap[int, int]()
	keys := make([]int, 0, deleteCount+3)
	for key := 0; len(keys) < deleteCount+2; key++ {
		if MapBucketIndex(m, key) == 0 {
			keys = append(keys, key)
			m.Store(key, key)
		}
	}
	for key := 0; ; key++ {
		if MapBucketIndex(m, key) == 1 {
			keys = append(keys, key)
			m.Store(key, key)
			break
		}
	}
	if stats := m.Stats(); stats.TotalBuckets <= stats.RootBuckets {
		t.Fatal("expected an overflow bucket")
	}
	var calls int
	var stopKey int
	deleted := make(map[int]bool)
	m.ComputeRange(func(key, value int) (int, ComputeOp) {
		calls++
		if calls <= deleteCount {
			deleted[key] = true
			return 0, DeleteOp
		}
		stopKey = key
		return -1, StopOp
	})
	if calls != deleteCount+1 {
		t.Fatalf("expected %d callbacks, got %d", deleteCount+1, calls)
	}
	if MapBucketIndex(m, stopKey) != 0 {
		t.Fatalf("expected stop in the same bucket as deletions, key %d", stopKey)
	}
	if size := m.Size(); size != len(keys)-deleteCount {
		t.Fatalf("expected size %d, got %d", len(keys)-deleteCount, size)
	}
	for _, key := range keys {
		v, ok := m.Load(key)
		if deleted[key] {
			if ok {
				t.Fatalf("deleted key %d is still present", key)
			}
		} else if !ok || v != key {
			t.Fatalf("expected (%d, true), got (%d, %v)", key, v, ok)
		}
	}
	// The bucket containing the stop entry must have been unlocked.
	done := make(chan struct{})
	go func() {
		m.Store(stopKey, 42)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("deadlock: stop entry bucket was not unlocked")
	}
	if v, ok := m.Load(stopKey); !ok || v != 42 {
		t.Fatalf("expected (42, true), got (%d, %v)", v, ok)
	}
}

func TestMapComputeRange_StopOpKeepsPriorUpdates(t *testing.T) {
	m := NewMap[int, int]()
	for i := range 10 {
		m.Store(i, i)
	}
	updated := make(map[int]bool)
	calls := 0
	m.ComputeRange(func(key, value int) (int, ComputeOp) {
		calls++
		if calls <= 2 {
			updated[key] = true
			return value + 100, UpdateOp
		}
		return -1, StopOp
	})
	if calls != 3 || m.Size() != 10 {
		t.Fatalf("expected 3 callbacks and size 10, got %d and %d", calls, m.Size())
	}
	for key := range 10 {
		want := key
		if updated[key] {
			want += 100
		}
		if v, ok := m.Load(key); !ok || v != want {
			t.Fatalf("expected (%d, true) for key %d, got (%d, %v)", want, key, v, ok)
		}
	}
}

func TestMapComputeRange_StopOpStillShrinks(t *testing.T) {
	const numEntries = 1500
	// The shrink threshold is deliberately sparse; leave only a handful
	// of entries so that a shrink is actually due before the early stop.
	const deleteCount = numEntries - 5
	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}
	roots := m.Stats().RootBuckets
	if roots <= DefaultMinMapTableLen {
		t.Fatalf("expected a grown table, got %d root buckets", roots)
	}
	deleted := make(map[int]bool, deleteCount)
	calls := 0
	m.ComputeRange(func(key, value int) (int, ComputeOp) {
		calls++
		if calls <= deleteCount {
			deleted[key] = true
			return 0, DeleteOp
		}
		return -1, StopOp
	})
	if calls != deleteCount+1 || len(deleted) != deleteCount {
		t.Fatalf("expected %d callbacks and %d deletions, got %d and %d", deleteCount+1, deleteCount, calls, len(deleted))
	}
	stats := m.Stats()
	if stats.Size != numEntries-deleteCount || m.Size() != numEntries-deleteCount {
		t.Fatalf("unexpected sizes: %d, %d", stats.Size, m.Size())
	}
	if stats.TotalShrinks == 0 || stats.RootBuckets >= roots {
		t.Fatalf("expected shrink after stop, got %d shrinks and %d root buckets (was %d)", stats.TotalShrinks, stats.RootBuckets, roots)
	}
	for key := range numEntries {
		v, ok := m.Load(key)
		if deleted[key] {
			if ok {
				t.Fatalf("deleted key %d is still present", key)
			}
		} else if !ok || v != key {
			t.Fatalf("expected (%d, true), got (%d, %v)", key, v, ok)
		}
	}
}

func TestMapComputeRange_StopOpNewerTableFallback(t *testing.T) {
	m := NewMap[int, int]()
	var keys [3]int
	for i := range keys {
		for key := 0; ; key++ {
			if MapBucketIndex(m, key) == uint64(i) {
				keys[i] = key
				m.Store(key, 0)
				break
			}
		}
	}
	calls := 0
	m.ComputeRange(func(key, value int) (int, ComputeOp) {
		calls++
		if calls == 1 {
			if key != keys[0] {
				t.Fatalf("expected first callback for key %d, got %d", keys[0], key)
			}
			// Like the existing newer-table fallback test, deliberately
			// replace the table while the old bucket is locked. Clear
			// takes no bucket locks; these stores target the new table.
			m.Clear()
			for _, k := range keys {
				m.Store(k, 10)
			}
			return value, CancelOp
		}
		if key != keys[1] || value != 10 {
			t.Fatalf("expected fallback callback for (%d, 10), got (%d, %d)", keys[1], key, value)
		}
		return -1, StopOp
	})
	if calls != 2 || m.Size() != len(keys) {
		t.Fatalf("expected 2 callbacks, size %d; got %d callbacks, size %d", len(keys), calls, m.Size())
	}
	for _, key := range keys {
		if v, ok := m.Load(key); !ok || v != 10 {
			t.Fatalf("expected (10, true) for key %d, got (%d, %v)", key, v, ok)
		}
	}
	done := make(chan struct{})
	go func() {
		m.Store(keys[1], 20)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("deadlock: fallback stop did not release the bucket")
	}
}

func TestMapCompute_StopOpPanics(t *testing.T) {
	for _, tc := range []struct {
		name    string
		keys    int
		present bool
	}{
		{"present", 1, true},
		{"missing", 1, false},
		{"missing in full bucket", EntriesPerMapBucket, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewMap[int, int]()
			keys := make([]int, 0, tc.keys+1)
			for key := 0; len(keys) < tc.keys+1; key++ {
				if MapBucketIndex(m, key) == 0 {
					keys = append(keys, key)
				}
			}
			for _, key := range keys[:tc.keys] {
				m.Store(key, key)
			}
			key := keys[tc.keys]
			if tc.present {
				key = keys[0]
			}
			func() {
				defer func() {
					if got := recover(); got != "unexpected compute op: 3" {
						t.Fatalf("expected StopOp panic, got %v", got)
					}
				}()
				m.Compute(key, func(old int, loaded bool) (int, ComputeOp) {
					if loaded != tc.present {
						t.Fatalf("unexpected loaded state: %v", loaded)
					}
					return -1, StopOp
				})
			}()
			v, ok := m.Load(key)
			if ok != tc.present || (ok && v != key) || m.Size() != tc.keys {
				t.Fatalf("unexpected map after panic: value %d, loaded %v, size %d", v, ok, m.Size())
			}
			done := make(chan struct{})
			go func() {
				m.Store(key, 42)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("deadlock: bucket was not unlocked after StopOp panic")
			}
			if v, ok := m.Load(key); !ok || v != 42 {
				t.Fatalf("expected (42, true), got (%d, %v)", v, ok)
			}
		})
	}
}

func TestMapComputeRange_StopOpConcurrentResize(t *testing.T) {
	const numBaseKeys = 16
	const numExtraKeys = 2000
	m := NewMap[int, int]()
	for i := range numBaseKeys {
		m.Store(i, i)
	}
	ready := make(chan struct{})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		first := true
		for {
			select {
			case <-stop:
				return
			default:
			}
			for i := range numExtraKeys {
				m.Store(numBaseKeys+i, i)
				if first && i == numExtraKeys/2 {
					close(ready)
				}
			}
			first = false
			for i := range numExtraKeys {
				m.Delete(numBaseKeys + i)
			}
			runtime.Gosched()
		}
	}()
	defer func() { close(stop); <-done }()
	<-ready
	for range 100 {
		calls := 0
		m.ComputeRange(func(key, value int) (int, ComputeOp) {
			calls++
			return -1, StopOp
		})
		if calls != 1 {
			t.Fatalf("expected one callback during resize, got %d", calls)
		}
	}
	for i := range numBaseKeys {
		if v, ok := m.Load(i); !ok || v != i {
			t.Fatalf("expected unchanged base key %d, got (%d, %v)", i, v, ok)
		}
	}
}

func TestMapComputeRange_UpdateOp(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	calls := 0
	m.ComputeRange(func(key string, value int) (int, ComputeOp) {
		if key != strconv.Itoa(value) {
			t.Fatalf("got unexpected key/value: %v/%v", key, value)
		}
		calls++
		return value*2 + 1, UpdateOp
	})
	if calls != numEntries {
		t.Fatalf("expected %d calls, got %d", numEntries, calls)
	}
	if size := m.Size(); size != numEntries {
		t.Fatalf("expected size %d, got %d", numEntries, size)
	}
	for i := range numEntries {
		v, ok := m.Load(strconv.Itoa(i))
		if !ok || v != i*2+1 {
			t.Fatalf("expected (%d, true), got (%d, %v) for %d", i*2+1, v, ok, i)
		}
	}
}

func TestMapComputeRange_DeleteOp(t *testing.T) {
	const numEntries = 1000
	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}
	calls := 0
	m.ComputeRange(func(key int, value int) (int, ComputeOp) {
		calls++
		if key%2 == 0 {
			return 42, DeleteOp
		}
		return 42, CancelOp
	})
	if calls != numEntries {
		t.Fatalf("expected %d calls, got %d", numEntries, calls)
	}
	if size := m.Size(); size != numEntries/2 {
		t.Fatalf("expected size %d, got %d", numEntries/2, size)
	}
	for i := range numEntries {
		v, ok := m.Load(i)
		if i%2 == 0 {
			if ok {
				t.Fatalf("key %d should have been deleted", i)
			}
			continue
		}
		if !ok || v != i {
			t.Fatalf("expected (%d, true), got (%d, %v) for %d", i, v, ok, i)
		}
	}

	calls = 0
	m.ComputeRange(func(key int, value int) (int, ComputeOp) {
		calls++
		return 42, DeleteOp
	})
	if calls != numEntries/2 {
		t.Fatalf("expected %d calls, got %d", numEntries/2, calls)
	}
	if size := m.Size(); size != 0 {
		t.Fatalf("expected size 0, got %d", size)
	}
	rangeCount := 0
	m.Range(func(key int, value int) bool {
		rangeCount++
		return true
	})
	if rangeCount != 0 {
		t.Fatalf("expected empty map, got %d entries", rangeCount)
	}
}

func TestMapComputeRange_OverflowBuckets(t *testing.T) {
	const numEntries = 13
	m := NewMap[int, int]()
	keys := make([]int, 0, numEntries)
	indexByKey := make(map[int]int, numEntries)
	for key := 0; len(keys) < numEntries; key++ {
		if MapBucketIndex(m, key) != 0 {
			continue
		}
		idx := len(keys)
		keys = append(keys, key)
		indexByKey[key] = idx
		m.Store(key, idx)
	}
	if stats := m.Stats(); stats.TotalBuckets <= stats.RootBuckets {
		t.Fatalf("expected overflow buckets, got %d total vs %d root", stats.TotalBuckets, stats.RootBuckets)
	}

	calls := 0
	m.ComputeRange(func(key int, value int) (int, ComputeOp) {
		calls++
		idx := indexByKey[key]
		if idx != value {
			t.Fatalf("got unexpected key/value: %d/%d", key, value)
		}
		switch idx % 3 {
		case 0:
			return 42, DeleteOp
		case 1:
			return value + 100, UpdateOp
		default:
			return value + 100, CancelOp
		}
	})
	if calls != numEntries {
		t.Fatalf("expected %d calls, got %d", numEntries, calls)
	}
	const expectedSize = numEntries - 5
	if size := m.Size(); size != expectedSize {
		t.Fatalf("expected size %d, got %d", expectedSize, size)
	}
	for idx, key := range keys {
		v, ok := m.Load(key)
		switch idx % 3 {
		case 0:
			if ok {
				t.Fatalf("key %d should have been deleted", key)
			}
		case 1:
			if !ok || v != idx+100 {
				t.Fatalf("expected (%d, true), got (%d, %v) for %d", idx+100, v, ok, key)
			}
		default:
			if !ok || v != idx {
				t.Fatalf("expected (%d, true), got (%d, %v) for %d", idx, v, ok, key)
			}
		}
	}

	calls = 0
	m.ComputeRange(func(key int, value int) (int, ComputeOp) {
		calls++
		return 0, DeleteOp
	})
	if calls != expectedSize {
		t.Fatalf("expected %d calls, got %d", expectedSize, calls)
	}
	if size := m.Size(); size != 0 {
		t.Fatalf("expected size 0, got %d", size)
	}
}

func TestMapComputeRange_NilValue(t *testing.T) {
	m := NewMap[string, *int]()
	zero := 0
	m.Store("nil", nil)
	m.Store("zero", &zero)
	calls := 0
	m.ComputeRange(func(key string, value *int) (*int, ComputeOp) {
		calls++
		switch key {
		case "nil":
			if value != nil {
				t.Fatalf("expected nil value, got %v", *value)
			}
		case "zero":
			if value == nil || *value != 0 {
				t.Fatalf("expected pointer to 0, got %v", value)
			}
		default:
			t.Fatalf("unexpected key %q", key)
		}
		return value, CancelOp
	})
	if calls != 2 {
		t.Fatalf("expected 2 calls, got %d", calls)
	}
	if size := m.Size(); size != 2 {
		t.Fatalf("expected size 2, got %d", size)
	}

	newValue := 42
	m.ComputeRange(func(key string, value *int) (*int, ComputeOp) {
		if key == "nil" {
			return nil, UpdateOp
		}
		return &newValue, UpdateOp
	})
	if v, ok := m.Load("nil"); !ok || v != nil {
		t.Fatalf("expected (nil, true), got (%v, %v)", v, ok)
	}
	if v, ok := m.Load("zero"); !ok || v == nil || *v != newValue {
		t.Fatalf("expected (%d, true), got (%v, %v)", newValue, v, ok)
	}
	if size := m.Size(); size != 2 {
		t.Fatalf("expected size 2, got %d", size)
	}

	m.ComputeRange(func(key string, value *int) (*int, ComputeOp) {
		return nil, DeleteOp
	})
	if size := m.Size(); size != 0 {
		t.Fatalf("expected size 0, got %d", size)
	}
}

func TestMapComputeRange_CallbackPanicReleasesLock(t *testing.T) {
	modes := []struct {
		name  string
		abort func()
		run   func(*testing.T, func())
	}{
		{name: "panic", abort: func() { panic(testPanicVal) }, run: expectPanic},
		{name: "goexit", abort: func() { runtime.Goexit() }, run: expectGoexit},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			m := NewMap[int, int]()
			keys := make([]int, 0, 4)
			for key := 0; len(keys) < 4; key++ {
				if MapBucketIndex(m, key) != 0 {
					continue
				}
				idx := len(keys)
				keys = append(keys, key)
				m.Store(key, idx+1)
			}
			calls := 0
			mode.run(t, func() {
				m.ComputeRange(func(key int, value int) (int, ComputeOp) {
					calls++
					if calls <= 2 {
						return 0, DeleteOp
					}
					mode.abort()
					return value, CancelOp
				})
			})
			if calls != 3 {
				t.Fatalf("expected 3 calls, got %d", calls)
			}
			if size := m.Size(); size != 2 {
				t.Fatalf("expected size 2, got %d", size)
			}
			for i := range 2 {
				if _, ok := m.Load(keys[i]); ok {
					t.Fatalf("key %d should have been deleted", keys[i])
				}
			}
			for i := 2; i < 4; i++ {
				if v, ok := m.Load(keys[i]); !ok || v != i+1 {
					t.Fatalf("expected (%d, true), got (%d, %v) for %d", i+1, v, ok, keys[i])
				}
			}
			done := make(chan struct{})
			go func() {
				m.Compute(keys[2], func(old int, loaded bool) (int, ComputeOp) {
					return old + 1, UpdateOp
				})
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("deadlock: bucket lock was not released")
			}
			if v, ok := m.Load(keys[2]); !ok || v != 4 {
				t.Fatalf("expected (4, true), got (%d, %v)", v, ok)
			}
		})
	}
}

func TestMapComputeRange_ConcurrentResize(t *testing.T) {
	const (
		numBaseKeys  = 16
		numExtraKeys = 2000
		numUpdaters  = 4
		numIters     = 20
		numLoaders   = 2
	)
	m := NewMap[int, int]()
	for i := range numBaseKeys {
		m.Store(i, 0)
	}

	ready := make(chan struct{})
	stop := make(chan struct{})
	var readyOnce sync.Once

	var resizerWG sync.WaitGroup
	resizerWG.Add(1)
	go func() {
		defer resizerWG.Done()
		firstCycle := true
		for {
			select {
			case <-stop:
				return
			default:
			}
			for i := range numExtraKeys {
				m.Store(numBaseKeys+i, 0)
				if firstCycle && i == numExtraKeys/2 {
					readyOnce.Do(func() { close(ready) })
				}
			}
			firstCycle = false
			for i := range numExtraKeys {
				m.Delete(numBaseKeys + i)
			}
		}
	}()

	var loaderWG sync.WaitGroup
	for range numLoaders {
		loaderWG.Add(1)
		go func() {
			defer loaderWG.Done()
			<-ready
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := range numBaseKeys {
					v, ok := m.Load(i)
					if !ok {
						t.Errorf("base key %d is missing", i)
						return
					}
					if v < 0 || v > numUpdaters*numIters {
						t.Errorf("unexpected value %d for base key %d", v, i)
						return
					}
				}
				runtime.Gosched()
			}
		}()
	}

	var deleterWG sync.WaitGroup
	deleterWG.Add(1)
	go func() {
		defer deleterWG.Done()
		<-ready
		for {
			select {
			case <-stop:
				return
			default:
			}
			m.ComputeRange(func(key int, value int) (int, ComputeOp) {
				if key >= numBaseKeys {
					return 0, DeleteOp
				}
				return value, CancelOp
			})
			runtime.Gosched()
		}
	}()

	var updaterWG sync.WaitGroup
	var totalCalls atomic.Int64
	for range numUpdaters {
		updaterWG.Add(1)
		go func() {
			defer updaterWG.Done()
			<-ready
			for range numIters {
				seen := make(map[int]struct{}, numBaseKeys)
				m.ComputeRange(func(key int, value int) (int, ComputeOp) {
					if _, dup := seen[key]; dup {
						t.Errorf("key %d visited more than once", key)
					}
					seen[key] = struct{}{}
					return value + 1, UpdateOp
				})
				totalCalls.Add(1)
			}
		}()
	}

	updaterWG.Wait()
	close(stop)
	loaderWG.Wait()
	deleterWG.Wait()
	resizerWG.Wait()

	expectedCalls := int64(numUpdaters * numIters)
	if calls := totalCalls.Load(); calls != expectedCalls {
		t.Fatalf("expected %d compute range calls, got %d", expectedCalls, calls)
	}
	for i := range numBaseKeys {
		v, ok := m.Load(i)
		if !ok || v != int(expectedCalls) {
			t.Fatalf("expected (%d, true), got (%d, %v) for base key %d", expectedCalls, v, ok, i)
		}
	}
	if size := m.Size(); size != numBaseKeys {
		t.Fatalf("expected size %d, got %d", numBaseKeys, size)
	}
	stats := m.Stats()
	if stats.TotalGrowths == 0 {
		t.Fatal("expected at least one table growth")
	}
	if stats.TotalShrinks == 0 {
		t.Fatal("expected at least one table shrink")
	}
}

func TestMapComputeRange_NewerTableFallback(t *testing.T) {
	m := NewMap[int, int]()
	findKey := func(bucket uint64, start int) int {
		t.Helper()
		for key := start; ; key++ {
			if MapBucketIndex(m, key) == bucket {
				return key
			}
		}
	}
	key0 := findKey(0, 0)
	key1 := findKey(1, key0+1)
	m.Store(key0, 0)
	m.Store(key1, 0)

	var calls int
	var cleared bool
	m.ComputeRange(func(key, value int) (int, ComputeOp) {
		calls++
		if !cleared {
			cleared = true
			if key != key0 {
				t.Fatalf("expected first callback for key %d, got %d", key0, key)
			}
			// Clear takes no bucket locks, and the stores go into the new
			// table while ComputeRange holds a lock on the old one.
			m.Clear()
			m.Store(key0, 10)
			m.Store(key1, 10)
			return value, CancelOp
		}
		if key != key1 {
			t.Fatalf("expected second callback for key %d, got %d", key1, key)
		}
		return value + 1, UpdateOp
	})
	if calls != 2 {
		t.Fatalf("expected 2 calls, got %d", calls)
	}
	if v, ok := m.Load(key0); !ok || v != 10 {
		t.Fatalf("expected (10, true), got (%d, %v) for key %d", v, ok, key0)
	}
	if v, ok := m.Load(key1); !ok || v != 11 {
		t.Fatalf("expected (11, true), got (%d, %v) for key %d", v, ok, key1)
	}
}

func TestMapComputeRange_CancelledResizeStillShrinks(t *testing.T) {
	const numEntries = 1500
	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}
	rootBuckets := m.Stats().RootBuckets
	if rootBuckets <= DefaultMinMapTableLen {
		t.Fatalf("expected table to grow, got %d root buckets", rootBuckets)
	}
	keysByBucket := make(map[uint64][]int)
	m.Range(func(key, value int) bool {
		bidx := MapBucketIndex(m, key)
		keysByBucket[bidx] = append(keysByBucket[bidx], key)
		return true
	})
	// Keep a key in the last nonempty bucket before the final bucket, and
	// empty all the buckets after it so a fallback has nothing to delete.
	var targetBucket uint64
	foundTarget := false
	for bidx := range keysByBucket {
		if bidx >= uint64(rootBuckets-1) {
			continue
		}
		if !foundTarget || bidx > targetBucket {
			targetBucket = bidx
			foundTarget = true
		}
	}
	if !foundTarget {
		t.Fatalf("expected a nonempty bucket before bucket %d", rootBuckets-1)
	}
	var keepKey int
	foundLowerBucket := false
	for bidx, keys := range keysByBucket {
		if bidx < targetBucket {
			foundLowerBucket = true
		}
		if bidx == targetBucket {
			keepKey = keys[0]
		}
	}
	if !foundLowerBucket {
		t.Fatalf("expected a nonempty bucket before bucket %d", targetBucket)
	}
	for bidx, keys := range keysByBucket {
		if bidx > targetBucket {
			for _, key := range keys {
				m.Delete(key)
			}
		}
	}

	resizeSeqCh := make(chan uint64, 1)
	var resizeStarted bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.ComputeRange(func(key, value int) (int, ComputeOp) {
			if key == keepKey {
				if !resizeStarted {
					resizeStarted = true
					resizeSeqCh <- MapStartResize(m)
				}
				return value, CancelOp
			}
			return 0, DeleteOp
		})
	}()

	seq := <-resizeSeqCh
	if !waitForTestGoroutineToSleepIn(t, "waitForNextTable", done) {
		MapEndResize(m, seq)
		<-done
		t.Fatal("ComputeRange did not wait for the resize")
	}
	// Cancel the resize without publishing a next table.
	MapEndResize(m, seq)
	<-done

	stats := m.Stats()
	if stats.TotalShrinks != 1 {
		t.Fatalf("expected 1 shrink, got %d", stats.TotalShrinks)
	}
	if stats.RootBuckets != rootBuckets/2 {
		t.Fatalf("expected %d root buckets, got %d", rootBuckets/2, stats.RootBuckets)
	}
	if stats.Size != 1 {
		t.Fatalf("expected size 1, got %d", stats.Size)
	}
	if v, ok := m.Load(keepKey); !ok || v != keepKey {
		t.Fatalf("expected (%d, true), got (%d, %v) for key %d", keepKey, v, ok, keepKey)
	}
}

func testMapStoreThenDeleteKeys[K integerKey](t *testing.T, numEntries int) {
	t.Helper()
	m := NewMap[K, K]()
	for i := range numEntries {
		m.Store(K(i), K(i))
	}
	for i := range numEntries {
		m.Delete(K(i))
		if _, ok := m.Load(K(i)); ok {
			t.Fatalf("value was not expected for %d", i)
		}
	}
}

func TestMapStoreThenDelete_TypedKeys(t *testing.T) {
	const n = 1000
	const nByte = 200
	t.Run("int", func(t *testing.T) { testMapStoreThenDeleteKeys[int](t, n) })
	t.Run("uint", func(t *testing.T) { testMapStoreThenDeleteKeys[uint](t, n) })
	t.Run("int8", func(t *testing.T) { testMapStoreThenDeleteKeys[int8](t, nByte) })
	t.Run("uint8", func(t *testing.T) { testMapStoreThenDeleteKeys[uint8](t, nByte) })
	t.Run("int16", func(t *testing.T) { testMapStoreThenDeleteKeys[int16](t, n) })
	t.Run("uint16", func(t *testing.T) { testMapStoreThenDeleteKeys[uint16](t, n) })
	t.Run("int32", func(t *testing.T) { testMapStoreThenDeleteKeys[int32](t, n) })
	t.Run("uint32", func(t *testing.T) { testMapStoreThenDeleteKeys[uint32](t, n) })
	t.Run("int64", func(t *testing.T) { testMapStoreThenDeleteKeys[int64](t, n) })
	t.Run("uint64", func(t *testing.T) { testMapStoreThenDeleteKeys[uint64](t, n) })
	t.Run("uintptr", func(t *testing.T) { testMapStoreThenDeleteKeys[uintptr](t, n) })
	t.Run("string", func(t *testing.T) {
		m := NewMap[string, int]()
		for i := range n {
			m.Store(strconv.Itoa(i), i)
		}
		for i := range n {
			m.Delete(strconv.Itoa(i))
			if _, ok := m.Load(strconv.Itoa(i)); ok {
				t.Fatalf("value was not expected for %d", i)
			}
		}
	})
	t.Run("struct", func(t *testing.T) {
		m := NewMap[point, string]()
		for i := range n {
			m.Store(point{int32(i), 42}, strconv.Itoa(i))
		}
		for i := range n {
			m.Delete(point{int32(i), 42})
			if _, ok := m.Load(point{int32(i), 42}); ok {
				t.Fatalf("value was not expected for %d", i)
			}
		}
	})
}

func testMapStoreThenLoadAndDeleteKeys[K integerKey](t *testing.T, numEntries int) {
	t.Helper()
	m := NewMap[K, K]()
	for i := range numEntries {
		m.Store(K(i), K(i))
	}
	for i := range numEntries {
		if _, loaded := m.LoadAndDelete(K(i)); !loaded {
			t.Fatalf("value was not found for %d", i)
		}
		if _, ok := m.Load(K(i)); ok {
			t.Fatalf("value was not expected for %d", i)
		}
	}
}

func TestMapStoreThenLoadAndDelete_TypedKeys(t *testing.T) {
	const n = 1000
	const nByte = 200
	t.Run("int", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[int](t, n) })
	t.Run("uint", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[uint](t, n) })
	t.Run("int8", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[int8](t, nByte) })
	t.Run("uint8", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[uint8](t, nByte) })
	t.Run("int16", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[int16](t, n) })
	t.Run("uint16", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[uint16](t, n) })
	t.Run("int32", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[int32](t, n) })
	t.Run("uint32", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[uint32](t, n) })
	t.Run("int64", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[int64](t, n) })
	t.Run("uint64", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[uint64](t, n) })
	t.Run("uintptr", func(t *testing.T) { testMapStoreThenLoadAndDeleteKeys[uintptr](t, n) })
	t.Run("string", func(t *testing.T) {
		m := NewMap[string, int]()
		for i := range n {
			m.Store(strconv.Itoa(i), i)
		}
		for i := range n {
			if v, loaded := m.LoadAndDelete(strconv.Itoa(i)); !loaded || v != i {
				t.Fatalf("value was not found or different for %d: %v", i, v)
			}
			if _, ok := m.Load(strconv.Itoa(i)); ok {
				t.Fatalf("value was not expected for %d", i)
			}
		}
	})
	t.Run("struct", func(t *testing.T) {
		m := NewMap[point, int]()
		for i := range n {
			m.Store(point{42, int32(i)}, i)
		}
		for i := range n {
			if _, loaded := m.LoadAndDelete(point{42, int32(i)}); !loaded {
				t.Fatalf("value was not found for %d", i)
			}
			if _, ok := m.Load(point{42, int32(i)}); ok {
				t.Fatalf("value was not expected for %d", i)
			}
		}
	})
}

func TestMapStoreThenParallelDelete_DoesNotShrinkBelowMinTableLen(t *testing.T) {
	const numEntries = 1000
	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}

	cdone := make(chan bool)
	go func() {
		for i := range numEntries {
			m.Delete(i)
		}
		cdone <- true
	}()
	go func() {
		for i := range numEntries {
			m.Delete(i)
		}
		cdone <- true
	}()

	// Wait for the goroutines to finish.
	<-cdone
	<-cdone

	stats := m.Stats()
	if stats.RootBuckets != DefaultMinMapTableLen {
		t.Fatalf("table length was different from the minimum: %d", stats.RootBuckets)
	}
}

func sizeBasedOnTypedRange(m *Map[string, int]) int {
	size := 0
	m.Range(func(key string, value int) bool {
		size++
		return true
	})
	return size
}

func TestMapSize(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	size := m.Size()
	if size != 0 {
		t.Fatalf("zero size expected: %d", size)
	}
	expectedSize := 0
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
		expectedSize++
		size := m.Size()
		if size != expectedSize {
			t.Fatalf("size of %d was expected, got: %d", expectedSize, size)
		}
		rsize := sizeBasedOnTypedRange(m)
		if size != rsize {
			t.Fatalf("size does not match number of entries in Range: %v, %v", size, rsize)
		}
	}
	for i := range numEntries {
		m.Delete(strconv.Itoa(i))
		expectedSize--
		size := m.Size()
		if size != expectedSize {
			t.Fatalf("size of %d was expected, got: %d", expectedSize, size)
		}
		rsize := sizeBasedOnTypedRange(m)
		if size != rsize {
			t.Fatalf("size does not match number of entries in Range: %v, %v", size, rsize)
		}
	}
}

func TestMapClear(t *testing.T) {
	const numEntries = 1000
	m := NewMap[string, int]()
	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	size := m.Size()
	if size != numEntries {
		t.Fatalf("size of %d was expected, got: %d", numEntries, size)
	}
	m.Clear()
	size = m.Size()
	if size != 0 {
		t.Fatalf("zero size was expected, got: %d", size)
	}
	rsize := sizeBasedOnTypedRange(m)
	if rsize != 0 {
		t.Fatalf("zero number of entries in Range was expected, got: %d", rsize)
	}
}

func assertMapCapacity[K comparable, V any](t *testing.T, m *Map[K, V], expectedCap int) {
	stats := m.Stats()
	if stats.Capacity != expectedCap {
		t.Fatalf("capacity was different from %d: %d", expectedCap, stats.Capacity)
	}
}

func TestNewMapWithPresize(t *testing.T) {
	assertMapCapacity(t, NewMap[string, string](), DefaultMinMapTableCap)
	assertMapCapacity(t, NewMap[string, string](WithPresize(0)), DefaultMinMapTableCap)
	assertMapCapacity(t, NewMap[string, string](WithPresize(-100)), DefaultMinMapTableCap)
	assertMapCapacity(t, NewMap[string, string](WithPresize(500)), 1280)
	assertMapCapacity(t, NewMap[int, int](WithPresize(1_000_000)), 2621440)
	assertMapCapacity(t, NewMap[point, point](WithPresize(100)), 160)
}

func TestDeprecatedNewMapOf(t *testing.T) {
	m := NewMapOf[string, int]()
	m.Store("foo", 42)
	v, ok := m.Load("foo")
	if !ok || v != 42 {
		t.Fatal("NewMapOf should work like NewMap")
	}
}

func TestDeprecatedWithSerialResize(t *testing.T) {
	// WithSerialResize is a no-op, just verify it doesn't panic
	m := NewMap[string, int](WithSerialResize())
	m.Store("foo", 42)
	v, ok := m.Load("foo")
	if !ok || v != 42 {
		t.Fatal("WithSerialResize should be a no-op")
	}
}

func TestNewMapWithPresize_DoesNotShrinkBelowMinTableLen(t *testing.T) {
	const minTableLen = 1024
	const numEntries = int(minTableLen * EntriesPerMapBucket * MapLoadFactor)
	m := NewMap[int, int](WithPresize(numEntries))
	for i := range 2 * numEntries {
		m.Store(i, i)
	}

	stats := m.Stats()
	if stats.RootBuckets <= minTableLen {
		t.Fatalf("table did not grow: %d", stats.RootBuckets)
	}

	for i := range 2 * numEntries {
		m.Delete(i)
	}

	stats = m.Stats()
	if stats.RootBuckets != minTableLen {
		t.Fatalf("table length was different from the minimum: %d", stats.RootBuckets)
	}
}

func TestNewMapGrowOnly_OnlyShrinksOnClear(t *testing.T) {
	const minTableLen = 128
	const numEntries = minTableLen * EntriesPerMapBucket
	m := NewMap[int, int](WithPresize(numEntries), WithGrowOnly())

	stats := m.Stats()
	initialTableLen := stats.RootBuckets

	for i := range 2 * numEntries {
		m.Store(i, i)
	}
	stats = m.Stats()
	maxTableLen := stats.RootBuckets
	if maxTableLen <= minTableLen {
		t.Fatalf("table did not grow: %d", maxTableLen)
	}

	for i := range numEntries {
		m.Delete(i)
	}
	stats = m.Stats()
	if stats.RootBuckets != maxTableLen {
		t.Fatalf("table length was different from the expected: %d", stats.RootBuckets)
	}

	m.Clear()
	stats = m.Stats()
	if stats.RootBuckets != initialTableLen {
		t.Fatalf("table length was different from the initial: %d", stats.RootBuckets)
	}
}

func TestMapResize(t *testing.T) {
	m := NewMap[string, int]()
	const numEntries = 100_000

	for i := range numEntries {
		m.Store(strconv.Itoa(i), i)
	}
	stats := m.Stats()
	if stats.Size != numEntries {
		t.Fatalf("size was too small: %d", stats.Size)
	}
	expectedCapacity := int(math.RoundToEven(MapLoadFactor+1)) * stats.RootBuckets * EntriesPerMapBucket
	if stats.Capacity > expectedCapacity {
		t.Fatalf("capacity was too large: %d, expected: %d", stats.Capacity, expectedCapacity)
	}
	if stats.RootBuckets <= DefaultMinMapTableLen {
		t.Fatalf("table was too small: %d", stats.RootBuckets)
	}
	if stats.TotalGrowths == 0 {
		t.Fatalf("non-zero total growths expected: %d", stats.TotalGrowths)
	}
	if stats.TotalShrinks > 0 {
		t.Fatalf("zero total shrinks expected: %d", stats.TotalShrinks)
	}
	// This is useful when debugging table resize and occupancy.
	// Use -v flag to see the output.
	t.Log(stats.ToString())

	for i := range numEntries {
		m.Delete(strconv.Itoa(i))
	}
	stats = m.Stats()
	if stats.Size > 0 {
		t.Fatalf("zero size was expected: %d", stats.Size)
	}
	expectedCapacity = stats.RootBuckets * EntriesPerMapBucket
	if stats.Capacity != expectedCapacity {
		t.Fatalf("capacity was too large: %d, expected: %d", stats.Capacity, expectedCapacity)
	}
	if stats.RootBuckets != DefaultMinMapTableLen {
		t.Fatalf("table was too large: %d", stats.RootBuckets)
	}
	if stats.TotalShrinks == 0 {
		t.Fatalf("non-zero total shrinks expected: %d", stats.TotalShrinks)
	}
	t.Log(stats.ToString())
}

func TestMapResize_CounterLenLimit(t *testing.T) {
	const numEntries = 1_000_000
	m := NewMap[string, string]()

	for i := range numEntries {
		m.Store("foo"+strconv.Itoa(i), "bar"+strconv.Itoa(i))
	}
	stats := m.Stats()
	if stats.Size != numEntries {
		t.Fatalf("size was too small: %d", stats.Size)
	}
	if stats.CounterLen != MaxMapCounterLen {
		t.Fatalf("number of counter stripes was too large: %d, expected: %d",
			stats.CounterLen, MaxMapCounterLen)
	}
}

func testParallelResize(t *testing.T, numGoroutines int) {
	m := NewMap[int, int]()

	// Fill the map to trigger resizing
	const initialEntries = 10000
	const newEntries = 5000
	for i := range initialEntries {
		m.Store(i, i*2)
	}

	// Start concurrent operations that should trigger helping behavior
	var wg sync.WaitGroup

	// Launch goroutines that will encounter resize operations
	for g := range numGoroutines {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()

			// Perform many operations to trigger resize and helping
			for i := range newEntries {
				key := goroutineID*newEntries + i + initialEntries
				m.Store(key, key*2)

				// Verify the value
				if val, ok := m.Load(key); !ok || val != key*2 {
					t.Errorf("Failed to load key %d: got %v, %v", key, val, ok)
					return
				}
			}
		}(g)
	}

	wg.Wait()

	// Verify all entries are present
	finalSize := m.Size()
	expectedSize := initialEntries + numGoroutines*newEntries
	if finalSize != expectedSize {
		t.Errorf("Expected size %d, got %d", expectedSize, finalSize)
	}

	stats := m.Stats()
	if stats.TotalGrowths == 0 {
		t.Error("Expected at least one table growth due to concurrent operations")
	}
}

func TestMapParallelResize(t *testing.T) {
	testParallelResize(t, 1)
	testParallelResize(t, runtime.GOMAXPROCS(0))
	testParallelResize(t, 100)
}

func testParallelResizeWithSameKeys(t *testing.T, numGoroutines int) {
	m := NewMap[int, int]()

	// Fill the map to trigger resizing
	const entries = 1000
	for i := range entries {
		m.Store(2*i, 2*i)
	}

	// Start concurrent operations that should trigger helping behavior
	var wg sync.WaitGroup

	// Launch goroutines that will encounter resize operations
	for g := range numGoroutines {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for i := range 10 * entries {
				m.Store(i, i)
			}
		}(g)
	}

	wg.Wait()

	// Verify all entries are present
	finalSize := m.Size()
	expectedSize := 10 * entries
	if finalSize != expectedSize {
		t.Errorf("Expected size %d, got %d", expectedSize, finalSize)
	}

	stats := m.Stats()
	if stats.TotalGrowths == 0 {
		t.Error("Expected at least one table growth due to concurrent operations")
	}
}

func TestMapParallelResize_IntersectingKeys(t *testing.T) {
	testParallelResizeWithSameKeys(t, 1)
	testParallelResizeWithSameKeys(t, runtime.GOMAXPROCS(0))
	testParallelResizeWithSameKeys(t, 100)
}

func testParallelShrinking(t *testing.T, numGoroutines int) {
	m := NewMap[int, int]()

	// Fill the map to trigger resizing
	const entries = 100000
	for i := range entries {
		m.Store(i, i)
	}

	// Start concurrent operations that should trigger helping behavior
	var wg sync.WaitGroup

	// Launch goroutines that will encounter resize operations
	for g := range numGoroutines {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for i := range entries {
				m.Delete(i)
			}
		}(g)
	}

	wg.Wait()

	// Verify all entries are present
	finalSize := m.Size()
	if finalSize != 0 {
		t.Errorf("Expected size 0, got %d", finalSize)
	}

	stats := m.Stats()
	if stats.TotalShrinks == 0 {
		t.Error("Expected at least one table shrinking due to concurrent operations")
	}
}

func TestMapParallelShrinking(t *testing.T) {
	testParallelShrinking(t, 1)
	testParallelShrinking(t, runtime.GOMAXPROCS(0))
	testParallelShrinking(t, 100)
}

func parallelSeqMapGrower(m *Map[int, int], numEntries int, positive bool, cdone chan bool) {
	for i := range numEntries {
		if positive {
			m.Store(i, i)
		} else {
			m.Store(-i, -i)
		}
	}
	cdone <- true
}

func TestMapParallelGrowth_GrowOnly(t *testing.T) {
	const numEntries = 100_000
	m := NewMap[int, int]()
	cdone := make(chan bool)
	go parallelSeqMapGrower(m, numEntries, true, cdone)
	go parallelSeqMapGrower(m, numEntries, false, cdone)
	// Wait for the goroutines to finish.
	<-cdone
	<-cdone
	// Verify map contents.
	for i := -numEntries + 1; i < numEntries; i++ {
		v, ok := m.Load(i)
		if !ok {
			t.Fatalf("value not found for %d", i)
		}
		if v != i {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
	if s := m.Size(); s != 2*numEntries-1 {
		t.Fatalf("unexpected size: %v", s)
	}
}

func parallelRandMapResizer(t *testing.T, m *Map[string, int], numIters, numEntries int, cdone chan bool) {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for range numIters {
		coin := r.Int63n(2)
		for j := range numEntries {
			if coin == 1 {
				m.Store(strconv.Itoa(j), j)
			} else {
				m.Delete(strconv.Itoa(j))
			}
		}
	}
	cdone <- true
}

func TestMapParallelGrowth(t *testing.T) {
	const numIters = 1_000
	const numEntries = 2 * EntriesPerMapBucket * DefaultMinMapTableLen
	m := NewMap[string, int]()
	cdone := make(chan bool)
	go parallelRandMapResizer(t, m, numIters, numEntries, cdone)
	go parallelRandMapResizer(t, m, numIters, numEntries, cdone)
	// Wait for the goroutines to finish.
	<-cdone
	<-cdone
	// Verify map contents.
	for i := range numEntries {
		v, ok := m.Load(strconv.Itoa(i))
		if !ok {
			// The entry may be deleted and that's ok.
			continue
		}
		if v != i {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
	s := m.Size()
	if s > numEntries {
		t.Fatalf("unexpected size: %v", s)
	}
	rs := sizeBasedOnTypedRange(m)
	if s != rs {
		t.Fatalf("size does not match number of entries in Range: %v, %v", s, rs)
	}
}

func parallelRandMapClearer(t *testing.T, m *Map[string, int], numIters, numEntries int, cdone chan bool) {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for range numIters {
		coin := r.Int63n(2)
		for j := range numEntries {
			if coin == 1 {
				m.Store(strconv.Itoa(j), j)
			} else {
				m.Clear()
			}
		}
	}
	cdone <- true
}

func TestMapParallelClear(t *testing.T) {
	const numIters = 100
	const numEntries = 1_000
	m := NewMap[string, int]()
	cdone := make(chan bool)
	go parallelRandMapClearer(t, m, numIters, numEntries, cdone)
	go parallelRandMapClearer(t, m, numIters, numEntries, cdone)
	// Wait for the goroutines to finish.
	<-cdone
	<-cdone
	// Verify map size.
	s := m.Size()
	if s > numEntries {
		t.Fatalf("unexpected size: %v", s)
	}
	rs := sizeBasedOnTypedRange(m)
	if s != rs {
		t.Fatalf("size does not match number of entries in Range: %v, %v", s, rs)
	}
}

func TestMapClearDuringClear(t *testing.T) {
	m := NewMap[int, int]()
	m.Store(1, 1)
	seq := MapStartResize(m)
	done := make(chan struct{})
	go func() {
		m.Clear()
		close(done)
	}()
	slept := waitForTestGoroutineToSleepIn(t, "waitForNextTable", done)
	table := MapEndClear(m, seq)
	<-done
	if !slept {
		t.Fatal("Clear did not wait for the first clear")
	}
	if MapCurrentTable(m) != table {
		t.Fatal("the waiting Clear replaced the table a second time")
	}
}

func TestMapStaleClear(t *testing.T) {
	m := NewMap[int, int]()
	table := MapCurrentTable(m)
	m.Clear()
	m.Store(1, 1)
	// Resume a Clear that read the old table before the first clear.
	if !MapClearSlow(m, table) || MapResizing(m) {
		t.Fatal("stale clear did not finish")
	}
	if _, ok := m.Load(1); !ok {
		t.Fatal("stale clear removed an entry stored after the first clear")
	}

	// A grow also replaces the table, but it preserves the entries.
	table = MapCurrentTable(m)
	MapGrow(m, table)
	if MapCurrentTable(m) == table {
		t.Fatal("the table did not grow")
	}
	if !MapClearSlow(m, table) || m.Size() != 0 {
		t.Fatal("clear after a grow did not empty the map")
	}
}

func TestMapClearDuringGrowth(t *testing.T) {
	const numRuns = 5
	const numOldEntries = 20_000
	for run := range numRuns {
		m := NewMap[int, int]()
		// Old keys: written once here and never again.
		for i := range numOldEntries {
			m.Store(i, i)
		}
		var stop atomic.Bool
		var wg sync.WaitGroup
		wg.Add(1)
		// The writer only adds new keys, which makes the map grow. It runs until
		// we catch it in a grow, so there is always another grow ahead.
		go func() {
			defer wg.Done()
			for i := numOldEntries; !stop.Load(); i++ {
				m.Store(i, i)
			}
		}()
		// Let the writer get to a random point first, so that runs catch grows
		// of different table sizes.
		target := numOldEntries + rand.Intn(5*numOldEntries)
		for m.Size() < target {
			runtime.Gosched()
		}
		// Wait until the writer is in the middle of a grow. With GOMAXPROCS=1,
		// this loop only sees a grow when the scheduler preempts the writer
		// during one, which may take a few time slices.
		for !MapResizing(m) {
			runtime.Gosched()
		}
		size := m.Size()
		// The writer only checks stop between stores, so it finishes the grow
		// it's in first, and Clear overlaps that grow.
		stop.Store(true)
		m.Clear()
		// Any old key still present means Clear did not clear.
		left := 0
		for i := range numOldEntries {
			if _, ok := m.Load(i); ok {
				left++
			}
		}
		wg.Wait()
		if left > 0 {
			t.Fatalf("run %d: %d of %d old entries left after Clear (target size %d, size %d when Clear was called)",
				run, left, numOldEntries, target, size)
		}
	}
}

func TestMapStaleGrow(t *testing.T) {
	tests := []struct {
		name string
		grow func(m *Map[int, int], table *MapTable[int, int]) bool
	}{
		// resize finds the table replaced before it starts a resize.
		{"BeforeResizeStart", MapGrow[int, int]},
		// The table is replaced right after that check, so resize finds
		// it replaced only after it started a resize, and must cancel it.
		{"AfterResizeStart", MapGrowSlow[int, int]},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			m := NewMap[int, int]()
			// A writer finds the table over the grow threshold, but another
			// goroutine grows it before the writer's grow.
			table := MapCurrentTable(m)
			MapGrow(m, table)
			if !test.grow(m, table) {
				t.Fatal("stale grow after a grow was not skipped")
			}
			// Checked first: a resize that was left running would block Clear.
			if MapResizing(m) {
				t.Fatal("map still resizing after a stale grow after a grow")
			}
			stats := m.Stats()
			if stats.RootBuckets != 2*DefaultMinMapTableLen || stats.TotalGrowths != 1 {
				t.Fatalf("stale grow after a grow: %d root buckets and %d growths, expected %d and 1",
					stats.RootBuckets, stats.TotalGrowths, 2*DefaultMinMapTableLen)
			}
			// Same, but Clear replaces the table.
			table = MapCurrentTable(m)
			m.Clear()
			if !test.grow(m, table) {
				t.Fatal("stale grow after a clear was not skipped")
			}
			if MapResizing(m) {
				t.Fatal("map still resizing after a stale grow after a clear")
			}
			stats = m.Stats()
			if stats.RootBuckets != DefaultMinMapTableLen || stats.TotalGrowths != 1 {
				t.Fatalf("stale grow after a clear: %d root buckets and %d growths, expected %d and 1",
					stats.RootBuckets, stats.TotalGrowths, DefaultMinMapTableLen)
			}
			// A grow of the current table still grows it.
			if !test.grow(m, MapCurrentTable(m)) {
				t.Fatal("grow of the current table was not done")
			}
			stats = m.Stats()
			if stats.RootBuckets != 2*DefaultMinMapTableLen || stats.TotalGrowths != 2 {
				t.Fatalf("grow: %d root buckets and %d growths, expected %d and 2",
					stats.RootBuckets, stats.TotalGrowths, 2*DefaultMinMapTableLen)
			}
			// Writers are not left waiting for a resize.
			m.Store(1, 1)
			if v, ok := m.Load(1); !ok || v != 1 {
				t.Fatalf("value for 1 was not found or different: %v", v)
			}
		})
	}
}

// waitForTestGoroutineToSleepIn waits until a goroutine started by the test
// sleeps on a sync.Cond in the given Map method. It returns false if done is
// closed first, which the goroutine must do when it finishes, or if neither
// happens within a few seconds.
//
// It parses the runtime.Stack output: the "[sync.Cond.Wait" goroutine status,
// and frames like "pkg.(*Map[...]).method(" and "pkg_test.TestName.func1(".
// This format is the same in Go 1.24 to 1.26. If a new Go release changes it,
// the tests that use this helper fail with "did not sleep" errors.
func waitForTestGoroutineToSleepIn(t *testing.T, method string, done <-chan struct{}) bool {
	buf := make([]byte, 1<<20)
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			// runtime.Stack silently cuts off the stacks that don't fit,
			// and the goroutine may be among them. Retry with a larger buffer.
			buf = make([]byte, 2*len(buf))
			continue
		}
		stacks := string(buf[:n])
		for _, g := range strings.Split(stacks, "\n\n") {
			if strings.Contains(g, "[sync.Cond.Wait") &&
				strings.Contains(g, ")."+method+"(") &&
				strings.Contains(g, t.Name()+".func") {
				return true
			}
		}
		select {
		case <-done:
			return false
		case <-time.After(time.Millisecond):
		}
	}
	return false
}

func TestMapWriterSleepsWhileResizeHasNoNextTable(t *testing.T) {
	m := NewMap[int, int]()
	// Writers see this while a grow or shrink allocates the next table,
	// and during a whole clear, which never publishes one.
	seq := MapStartResize(m)
	done := make(chan struct{})
	go func() {
		m.Store(1, 1)
		close(done)
	}()
	slept := waitForTestGoroutineToSleepIn(t, "waitForNextTable", done)
	MapEndResize(m, seq)
	<-done
	if !slept {
		t.Fatal("writer did not sleep while the resize had no next table")
	}
	if v, ok := m.Load(1); !ok || v != 1 {
		t.Fatalf("value for 1 was not found or different: %v", v)
	}
}

func TestMapSleepingWriterHelpsWithTransfer(t *testing.T) {
	const numEntries = 1000
	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}
	rootBuckets := m.Stats().RootBuckets
	seq := MapStartResize(m)
	done := make(chan struct{})
	go func() {
		m.Store(-1, -1)
		close(done)
	}()
	if !waitForTestGoroutineToSleepIn(t, "waitForNextTable", done) {
		MapEndResize(m, seq)
		<-done
		t.Fatal("writer did not sleep while the resize had no next table")
	}
	// Nothing else copies the entries, so the writer must wake up and copy
	// them all. Then it sleeps until the resize ends.
	MapPublishGrowTable(m)
	helped := waitForTestGoroutineToSleepIn(t, "waitForResize", done)
	MapEndResize(m, seq)
	<-done
	if !helped {
		t.Fatal("writer did not wake up to help with the transfer")
	}
	if stats := m.Stats(); stats.RootBuckets != 2*rootBuckets {
		t.Fatalf("%d root buckets, expected %d", stats.RootBuckets, 2*rootBuckets)
	}
	if size := m.Size(); size != numEntries+1 {
		t.Fatalf("size of %d was expected, got: %d", numEntries+1, size)
	}
	for i := -1; i < numEntries; i++ {
		if v, ok := m.Load(i); !ok || v != i {
			t.Fatalf("value for %d was not found or different: %v", i, v)
		}
	}
}

func TestMapHelperDoesNotSleepThroughNextResize(t *testing.T) {
	const numEntries = 1000
	// The next resize must start before the woken writer stores its entry.
	// The writer rarely wins that race, but an attempt where it does tests
	// nothing, so it's repeated.
	const maxAttempts = 20
	for range maxAttempts {
		m := NewMap[int, int]()
		for i := range numEntries {
			m.Store(i, i)
		}
		seq := MapStartResize(m)
		done := make(chan struct{})
		go func() {
			m.Store(-1, -1)
			close(done)
		}()
		if !waitForTestGoroutineToSleepIn(t, "waitForNextTable", done) {
			MapEndResize(m, seq)
			<-done
			t.Fatal("writer did not sleep while the resize had no next table")
		}
		MapPublishGrowTable(m)
		if !waitForTestGoroutineToSleepIn(t, "waitForResize", done) {
			MapEndResize(m, seq)
			<-done
			t.Fatal("writer did not wake up to help with the transfer")
		}
		// End the resize and start the next one before the woken writer
		// gets to check the resize state, like a Clear loop would.
		MapEndResize(m, seq)
		nextSeq := MapStartResize(m)
		// The writer must not sleep until the next resize ends. Unless it
		// stored the entry before the next resize started, it now waits
		// for the next resize to publish its next table, to help with it.
		slept := waitForTestGoroutineToSleepIn(t, "waitForNextTable", done)
		finished := false
		select {
		case <-done:
			finished = true
		default:
		}
		MapEndResize(m, nextSeq)
		<-done
		if v, ok := m.Load(-1); !ok || v != -1 {
			t.Fatalf("value for -1 was not found or different: %v", v)
		}
		if slept {
			return
		}
		if !finished {
			t.Fatal("writer slept through the next resize")
		}
	}
	t.Fatalf("writer stored its entry before the next resize started in all %d attempts", maxAttempts)
}

func TestMapClearLoopDoesNotStarveWriters(t *testing.T) {
	const maxClears = 100
	// With a single P and no GC, the writer runs only when this goroutine
	// lets it, so the outcome doesn't depend on timing.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	m := NewMap[int, int]()
	seq := MapStartResize(m)
	done := make(chan struct{})
	go func() {
		m.Store(1, 1)
		close(done)
	}()
	if !waitForTestGoroutineToSleepIn(t, "waitForNextTable", done) {
		MapEndResize(m, seq)
		<-done
		t.Fatal("writer did not sleep while the resize had no next table")
	}
	// Wake up the writer and clear the map in a loop before it gets to run,
	// like a Clear loop does to the writers that ran into one of its clears.
	// Clear must let the writer run, or the writer finds a clear in progress
	// whenever it gets to run on its own, and goes back to sleep.
	MapEndResize(m, seq)
	stored := false
	for i := 0; i < maxClears && !stored; i++ {
		m.Clear()
		select {
		case <-done:
			stored = true
		default:
		}
	}
	<-done
	if !stored {
		t.Fatalf("writer did not get to store its entry during %d clears", maxClears)
	}
}

func parallelSeqMapStorer(t *testing.T, m *Map[string, int], storeEach, numIters, numEntries int, cdone chan bool) {
	for range numIters {
		for j := range numEntries {
			if storeEach == 0 || j%storeEach == 0 {
				m.Store(strconv.Itoa(j), j)
				// Due to atomic snapshots we must see a "<j>"/j pair.
				v, ok := m.Load(strconv.Itoa(j))
				if !ok {
					t.Errorf("value was not found for %d", j)
					break
				}
				if v != j {
					t.Errorf("value was not expected for %d: %d", j, v)
					break
				}
			}
		}
	}
	cdone <- true
}

func TestMapParallelStores(t *testing.T) {
	const numStorers = 4
	const numIters = 10_000
	const numEntries = 100
	m := NewMap[string, int]()
	cdone := make(chan bool)
	for i := range numStorers {
		go parallelSeqMapStorer(t, m, i, numIters, numEntries, cdone)
	}
	// Wait for the goroutines to finish.
	for range numStorers {
		<-cdone
	}
	// Verify map contents.
	for i := range numEntries {
		v, ok := m.Load(strconv.Itoa(i))
		if !ok {
			t.Fatalf("value not found for %d", i)
		}
		if v != i {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
}

func parallelRandMapStorer(t *testing.T, m *Map[string, int], numIters, numEntries int, cdone chan bool) {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for range numIters {
		j := r.Intn(numEntries)
		if v, loaded := m.LoadOrStore(strconv.Itoa(j), j); loaded {
			if v != j {
				t.Errorf("value was not expected for %d: %d", j, v)
			}
		}
	}
	cdone <- true
}

func parallelRandMapDeleter(t *testing.T, m *Map[string, int], numIters, numEntries int, cdone chan bool) {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for range numIters {
		j := r.Intn(numEntries)
		if v, loaded := m.LoadAndDelete(strconv.Itoa(j)); loaded {
			if v != j {
				t.Errorf("value was not expected for %d: %d", j, v)
			}
		}
	}
	cdone <- true
}

func parallelMapLoader(t *testing.T, m *Map[string, int], numIters, numEntries int, cdone chan bool) {
	for range numIters {
		for j := range numEntries {
			// Due to atomic snapshots we must either see no entry, or a "<j>"/j pair.
			if v, ok := m.Load(strconv.Itoa(j)); ok {
				if v != j {
					t.Errorf("value was not expected for %d: %d", j, v)
				}
			}
		}
	}
	cdone <- true
}

func TestMapAtomicSnapshot(t *testing.T) {
	const numIters = 100_000
	const numEntries = 100
	m := NewMap[string, int]()
	cdone := make(chan bool)
	// Update or delete random entry in parallel with loads.
	go parallelRandMapStorer(t, m, numIters, numEntries, cdone)
	go parallelRandMapDeleter(t, m, numIters, numEntries, cdone)
	go parallelMapLoader(t, m, numIters, numEntries, cdone)
	// Wait for the goroutines to finish.
	for range 3 {
		<-cdone
	}
}

func TestMapParallelStoresAndDeletes(t *testing.T) {
	const numWorkers = 2
	const numIters = 100_000
	const numEntries = 1000
	m := NewMap[string, int]()
	cdone := make(chan bool)
	// Update random entry in parallel with deletes.
	for range numWorkers {
		go parallelRandMapStorer(t, m, numIters, numEntries, cdone)
		go parallelRandMapDeleter(t, m, numIters, numEntries, cdone)
	}
	// Wait for the goroutines to finish.
	for range 2 * numWorkers {
		<-cdone
	}
}

func parallelMapComputer(m *Map[uint64, uint64], numIters, numEntries int, cdone chan bool) {
	for range numIters {
		for j := range numEntries {
			m.Compute(uint64(j), func(oldValue uint64, loaded bool) (newValue uint64, op ComputeOp) {
				return oldValue + 1, UpdateOp
			})
		}
	}
	cdone <- true
}

func TestMapParallelComputes(t *testing.T) {
	const numWorkers = 4 // Also stands for numEntries.
	const numIters = 10_000
	m := NewMap[uint64, uint64]()
	cdone := make(chan bool)
	for range numWorkers {
		go parallelMapComputer(m, numIters, numWorkers, cdone)
	}
	// Wait for the goroutines to finish.
	for range numWorkers {
		<-cdone
	}
	// Verify map contents.
	for i := range numWorkers {
		v, ok := m.Load(uint64(i))
		if !ok {
			t.Fatalf("value not found for %d", i)
		}
		if v != numWorkers*numIters {
			t.Fatalf("values do not match for %d: %v", i, v)
		}
	}
}

func parallelRangeMapStorer(m *Map[int, int], numEntries int, stopFlag *int64, cdone chan bool) {
	for {
		for i := range numEntries {
			m.Store(i, i)
		}
		if atomic.LoadInt64(stopFlag) != 0 {
			break
		}
	}
	cdone <- true
}

func parallelRangeMapDeleter(m *Map[int, int], numEntries int, stopFlag *int64, cdone chan bool) {
	for {
		for i := range numEntries {
			m.Delete(i)
		}
		if atomic.LoadInt64(stopFlag) != 0 {
			break
		}
	}
	cdone <- true
}

func TestMapParallelRange(t *testing.T) {
	const numEntries = 10_000
	m := NewMap[int, int](WithPresize(numEntries))
	for i := range numEntries {
		m.Store(i, i)
	}
	// Start goroutines that would be storing and deleting items in parallel.
	cdone := make(chan bool)
	stopFlag := int64(0)
	go parallelRangeMapStorer(m, numEntries, &stopFlag, cdone)
	go parallelRangeMapDeleter(m, numEntries, &stopFlag, cdone)
	// Iterate the map and verify that no duplicate keys were met.
	met := make(map[int]int)
	m.Range(func(key int, value int) bool {
		if key != value {
			t.Fatalf("got unexpected value for key %d: %d", key, value)
			return false
		}
		met[key] += 1
		return true
	})
	if len(met) == 0 {
		t.Fatal("no entries were met when iterating")
	}
	for k, c := range met {
		if c != 1 {
			t.Fatalf("met key %d multiple times: %d", k, c)
		}
	}
	// Make sure that both goroutines finish.
	atomic.StoreInt64(&stopFlag, 1)
	<-cdone
	<-cdone
}

func parallelMapShrinker(t *testing.T, m *Map[uint64, *point], numIters, numEntries int, stopFlag *int64, cdone chan bool) {
	for range numIters {
		for j := range numEntries {
			if p, loaded := m.LoadOrStore(uint64(j), &point{int32(j), int32(j)}); loaded {
				t.Errorf("value was present for %d: %v", j, p)
			}
		}
		for j := range numEntries {
			m.Delete(uint64(j))
		}
	}
	atomic.StoreInt64(stopFlag, 1)
	cdone <- true
}

func parallelMapUpdater(t *testing.T, m *Map[uint64, *point], idx int, stopFlag *int64, cdone chan bool) {
	for atomic.LoadInt64(stopFlag) != 1 {
		sleepUs := int(Cheaprand() % 10)
		if p, loaded := m.LoadOrStore(uint64(idx), &point{int32(idx), int32(idx)}); loaded {
			t.Errorf("value was present for %d: %v", idx, p)
		}
		time.Sleep(time.Duration(sleepUs) * time.Microsecond)
		if _, ok := m.Load(uint64(idx)); !ok {
			t.Errorf("value was not found for %d", idx)
		}
		m.Delete(uint64(idx))
	}
	cdone <- true
}

func TestMapDoesNotLoseEntriesOnResize(t *testing.T) {
	const numIters = 10_000
	const numEntries = 128
	m := NewMap[uint64, *point]()
	cdone := make(chan bool)
	stopFlag := int64(0)
	go parallelMapShrinker(t, m, numIters, numEntries, &stopFlag, cdone)
	go parallelMapUpdater(t, m, numEntries, &stopFlag, cdone)
	// Wait for the goroutines to finish.
	<-cdone
	<-cdone
	// Verify map contents.
	if s := m.Size(); s != 0 {
		t.Fatalf("map is not empty: %d", s)
	}
}

func TestMapStats(t *testing.T) {
	m := NewMap[int, int]()

	stats := m.Stats()
	if stats.RootBuckets != DefaultMinMapTableLen {
		t.Fatalf("unexpected number of root buckets: %d", stats.RootBuckets)
	}
	if stats.TotalBuckets != stats.RootBuckets {
		t.Fatalf("unexpected number of total buckets: %d", stats.TotalBuckets)
	}
	if stats.EmptyBuckets != stats.RootBuckets {
		t.Fatalf("unexpected number of empty buckets: %d", stats.EmptyBuckets)
	}
	if stats.Capacity != EntriesPerMapBucket*DefaultMinMapTableLen {
		t.Fatalf("unexpected capacity: %d", stats.Capacity)
	}
	if stats.Size != 0 {
		t.Fatalf("unexpected size: %d", stats.Size)
	}
	if stats.Counter != 0 {
		t.Fatalf("unexpected counter: %d", stats.Counter)
	}
	if stats.CounterLen != 8 {
		t.Fatalf("unexpected counter length: %d", stats.CounterLen)
	}

	for i := range 200 {
		m.Store(i, i)
	}

	stats = m.Stats()
	if stats.RootBuckets != 2*DefaultMinMapTableLen {
		t.Fatalf("unexpected number of root buckets: %d", stats.RootBuckets)
	}
	if stats.TotalBuckets < stats.RootBuckets {
		t.Fatalf("unexpected number of total buckets: %d", stats.TotalBuckets)
	}
	if stats.EmptyBuckets >= stats.RootBuckets {
		t.Fatalf("unexpected number of empty buckets: %d", stats.EmptyBuckets)
	}
	if stats.Capacity < 2*EntriesPerMapBucket*DefaultMinMapTableLen {
		t.Fatalf("unexpected capacity: %d", stats.Capacity)
	}
	if stats.Size != 200 {
		t.Fatalf("unexpected size: %d", stats.Size)
	}
	if stats.Counter != 200 {
		t.Fatalf("unexpected counter: %d", stats.Counter)
	}
	if stats.CounterLen != 8 {
		t.Fatalf("unexpected counter length: %d", stats.CounterLen)
	}
}

// This test is meant for the race detector: Stats must not race with
// the stores that append overflow buckets.
func TestMapStats_ConcurrentStores(t *testing.T) {
	const numRuns = 100
	// This is below the grow threshold, so all stores go to the initial table,
	// and some of them append an overflow bucket while Stats reads the chain.
	const numEntries = 100
	for range numRuns {
		m := NewMap[int, int]()
		var done atomic.Bool
		go func() {
			for i := range numEntries {
				m.Store(i, i)
			}
			done.Store(true)
		}()
		for !done.Load() {
			if stats := m.Stats(); stats.Size > numEntries {
				t.Fatalf("size was too large: %d", stats.Size)
			}
			runtime.Gosched()
		}
		stats := m.Stats()
		if stats.Size != numEntries {
			t.Fatalf("size was different from the expected: %d", stats.Size)
		}
		if stats.TotalGrowths != 0 {
			t.Fatalf("zero total growths expected: %d", stats.TotalGrowths)
		}
	}
}

func TestToPlainMap_NilPointer(t *testing.T) {
	pm := ToPlainMap[int, int](nil)
	if len(pm) != 0 {
		t.Fatalf("got unexpected size of nil map copy: %d", len(pm))
	}
}

func TestToPlainMap(t *testing.T) {
	const numEntries = 1000
	m := NewMap[int, int]()
	for i := range numEntries {
		m.Store(i, i)
	}
	pm := ToPlainMap[int, int](m)
	if len(pm) != numEntries {
		t.Fatalf("got unexpected size of nil map copy: %d", len(pm))
	}
	for i := range numEntries {
		if v := pm[i]; v != i {
			t.Fatalf("unexpected value for key %d: %d", i, v)
		}
	}
}

func TestMapCallbackPanicReleasesLock(t *testing.T) {
	assertBucketUnlocked := func(t *testing.T, m *Map[string, int], key string, wantVal int) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			m.Compute(key, func(old int, loaded bool) (int, ComputeOp) {
				return old + 1, UpdateOp
			})
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("deadlock: bucket lock was not released")
		}
		if v, ok := m.Load(key); !ok || v != wantVal {
			t.Fatalf("got (%d, %v), expected (%d, true)", v, ok, wantVal)
		}
	}

	fillBucket := func(t *testing.T, m *Map[string, int]) string {
		t.Helper()
		const targetBucket = 0
		stored := 0
		for i := 0; ; i++ {
			k := "k" + strconv.Itoa(i)
			if MapBucketIndex(m, k) != targetBucket {
				continue
			}
			if stored < EntriesPerMapBucket {
				m.Store(k, stored)
				stored++
				continue
			}
			stats := m.Stats()
			if stats.TotalBuckets != stats.RootBuckets {
				t.Fatalf("expected no overflow buckets yet, got %d total vs %d root", stats.TotalBuckets, stats.RootBuckets)
			}
			return k
		}
	}

	exitModes := []struct {
		name  string
		abort func()
		run   func(t *testing.T, fn func())
	}{
		{
			name:  "panic",
			abort: func() { panic(testPanicVal) },
			run:   expectPanic,
		},
		{
			name:  "goexit",
			abort: func() { runtime.Goexit() },
			run:   expectGoexit,
		},
	}

	for _, mode := range exitModes {
		t.Run("Compute/existing-key/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()
			m.Store("k", 1)

			mode.run(t, func() {
				m.Compute("k", func(old int, loaded bool) (int, ComputeOp) {
					mode.abort()
					return old, CancelOp
				})
			})

			assertBucketUnlocked(t, m, "k", 2)
		})

		t.Run("Compute/missing-key-free-slot/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()

			mode.run(t, func() {
				m.Compute("k", func(old int, loaded bool) (int, ComputeOp) {
					mode.abort()
					return old, CancelOp
				})
			})

			if _, ok := m.Load("k"); ok {
				t.Fatal("key should not exist after aborted Compute")
			}
			assertBucketUnlocked(t, m, "k", 1)
		})

		t.Run("Compute/missing-key-full-bucket/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()
			k := fillBucket(t, m)

			mode.run(t, func() {
				m.Compute(k, func(old int, loaded bool) (int, ComputeOp) {
					mode.abort()
					return old, CancelOp
				})
			})

			if _, ok := m.Load(k); ok {
				t.Fatal("key should not exist after aborted Compute")
			}
			if stats := m.Stats(); stats.TotalBuckets != stats.RootBuckets {
				t.Fatalf("expected no overflow bucket after aborted Compute, got %d total vs %d root", stats.TotalBuckets, stats.RootBuckets)
			}
			assertBucketUnlocked(t, m, k, 1)
			if stats := m.Stats(); stats.TotalBuckets != stats.RootBuckets+1 {
				t.Fatalf("expected overflow bucket after follow-up Compute, got %d total vs %d root", stats.TotalBuckets, stats.RootBuckets)
			}
		})

		t.Run("LoadOrCompute/missing-key-free-slot/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()

			mode.run(t, func() {
				m.LoadOrCompute("k", func() (int, bool) {
					mode.abort()
					return 0, true
				})
			})

			if _, ok := m.Load("k"); ok {
				t.Fatal("key should not exist after aborted LoadOrCompute")
			}
			assertBucketUnlocked(t, m, "k", 1)
		})

		t.Run("LoadOrCompute/missing-key-full-bucket/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()
			k := fillBucket(t, m)

			mode.run(t, func() {
				m.LoadOrCompute(k, func() (int, bool) {
					mode.abort()
					return 0, true
				})
			})

			if _, ok := m.Load(k); ok {
				t.Fatal("key should not exist after aborted LoadOrCompute")
			}
			if stats := m.Stats(); stats.TotalBuckets != stats.RootBuckets {
				t.Fatalf("expected no overflow bucket after aborted LoadOrCompute, got %d total vs %d root", stats.TotalBuckets, stats.RootBuckets)
			}
			assertBucketUnlocked(t, m, k, 1)
			if stats := m.Stats(); stats.TotalBuckets != stats.RootBuckets+1 {
				t.Fatalf("expected overflow bucket after follow-up Compute, got %d total vs %d root", stats.TotalBuckets, stats.RootBuckets)
			}
		})

		t.Run("DeleteMatching/no-deletions/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()
			m.Store("k", 1)

			mode.run(t, func() {
				m.DeleteMatching(func(key string, val int) (del, stop bool) {
					mode.abort()
					return false, false
				})
			})

			if size := m.Size(); size != 1 {
				t.Fatalf("got size %d, expected 1", size)
			}
			assertBucketUnlocked(t, m, "k", 2)
		})

		t.Run("DeleteMatching/after-partial-bucket-delete/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()
			overflowKey := fillBucket(t, m)
			m.Store(overflowKey, EntriesPerMapBucket)
			if stats := m.Stats(); stats.TotalBuckets != stats.RootBuckets+1 {
				t.Fatalf("expected 1 overflow bucket, got %d total vs %d root", stats.TotalBuckets, stats.RootBuckets)
			}

			seen := 0
			var abortedKey string
			var abortedVal int
			mode.run(t, func() {
				m.DeleteMatching(func(key string, val int) (del, stop bool) {
					seen++
					if seen <= EntriesPerMapBucket {
						return true, false
					}
					abortedKey = key
					abortedVal = val
					mode.abort()
					return false, false
				})
			})

			if size := m.Size(); size != 1 {
				t.Fatalf("got size %d, expected 1", size)
			}
			assertBucketUnlocked(t, m, abortedKey, abortedVal+1)
		})

		t.Run("DeleteMatching/after-previous-bucket-delete/"+mode.name, func(t *testing.T) {
			m := NewMap[string, int]()
			var bucket0Keys []string
			var bucket1Key string
			for i := 0; len(bucket0Keys) < 2 || bucket1Key == ""; i++ {
				k := "k" + strconv.Itoa(i)
				switch MapBucketIndex(m, k) {
				case 0:
					if len(bucket0Keys) < 2 {
						m.Store(k, len(bucket0Keys)+1)
						bucket0Keys = append(bucket0Keys, k)
					}
				case 1:
					if bucket1Key == "" {
						m.Store(k, 10)
						bucket1Key = k
					}
				}
			}

			mode.run(t, func() {
				m.DeleteMatching(func(key string, val int) (del, stop bool) {
					if key == bucket1Key {
						mode.abort()
					}
					return true, false
				})
			})

			if size := m.Size(); size != 1 {
				t.Fatalf("got size %d, expected 1", size)
			}
			for _, k := range bucket0Keys {
				if _, ok := m.Load(k); ok {
					t.Fatalf("key %q should have been deleted", k)
				}
			}
			assertBucketUnlocked(t, m, bucket1Key, 11)
		})
	}
}

func BenchmarkMap_NoWarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		if bc.readPercentage == 100 {
			// This benchmark doesn't make sense without a warm-up.
			continue
		}
		b.Run(bc.name, func(b *testing.B) {
			m := NewMap[string, int]()
			benchmarkMapStringKeys(b, func(k string) (int, bool) {
				return m.Load(k)
			}, func(k string, v int) {
				m.Store(k, v)
			}, func(k string) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

func BenchmarkMap_WarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		b.Run(bc.name, func(b *testing.B) {
			m := NewMap[string, int](WithPresize(benchmarkNumEntries))
			for i := range benchmarkNumEntries {
				m.Store(benchmarkKeyPrefix+strconv.Itoa(i), i)
			}
			b.ResetTimer()
			benchmarkMapStringKeys(b, func(k string) (int, bool) {
				return m.Load(k)
			}, func(k string, v int) {
				m.Store(k, v)
			}, func(k string) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

func BenchmarkMapStandard_NoWarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		if bc.readPercentage == 100 {
			// This benchmark doesn't make sense without a warm-up.
			continue
		}
		b.Run(bc.name, func(b *testing.B) {
			var m sync.Map
			benchmarkMapStringKeys(b, func(k string) (int, bool) {
				v, ok := m.Load(k)
				if ok {
					return v.(int), true
				}
				return 0, false
			}, func(k string, v int) {
				m.Store(k, v)
			}, func(k string) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

func BenchmarkMapStandard_WarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		b.Run(bc.name, func(b *testing.B) {
			var m sync.Map
			for i := range benchmarkNumEntries {
				m.Store(benchmarkKeyPrefix+strconv.Itoa(i), i)
			}
			b.ResetTimer()
			benchmarkMapStringKeys(b, func(k string) (int, bool) {
				v, ok := m.Load(k)
				if ok {
					return v.(int), true
				}
				return 0, false
			}, func(k string, v int) {
				m.Store(k, v)
			}, func(k string) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

func BenchmarkMapRWMutex_WarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		b.Run(bc.name, func(b *testing.B) {
			var mu sync.RWMutex
			m := make(map[string]int, benchmarkNumEntries)
			for i := range benchmarkNumEntries {
				m[benchmarkKeyPrefix+strconv.Itoa(i)] = i
			}
			b.ResetTimer()
			benchmarkMapStringKeys(b, func(k string) (int, bool) {
				mu.RLock()
				v, ok := m[k]
				mu.RUnlock()
				return v, ok
			}, func(k string, v int) {
				mu.Lock()
				m[k] = v
				mu.Unlock()
			}, func(k string) {
				mu.Lock()
				delete(m, k)
				mu.Unlock()
			}, bc.readPercentage)
		})
	}
}

func benchmarkMapStringKeysN(
	b *testing.B,
	keys []string,
	loadFn func(k string) (int, bool),
	storeFn func(k string, v int),
	deleteFn func(k string),
	readPercentage int,
) {
	n := uint32(len(keys))
	runParallel(b, func(pb *testing.PB) {
		// convert percent to permille to support 99% case
		storeThreshold := 10 * readPercentage
		deleteThreshold := 10*readPercentage + ((1000 - 10*readPercentage) / 2)
		for pb.Next() {
			op := int(Cheaprand() % 1000)
			i := int(Cheaprand() % n)
			if op >= deleteThreshold {
				deleteFn(keys[i])
			} else if op >= storeThreshold {
				storeFn(keys[i], i)
			} else {
				loadFn(keys[i])
			}
		}
	})
}

func benchmarkMapStringKeys(
	b *testing.B,
	loadFn func(k string) (int, bool),
	storeFn func(k string, v int),
	deleteFn func(k string),
	readPercentage int,
) {
	benchmarkMapStringKeysN(b, benchmarkKeys, loadFn, storeFn, deleteFn, readPercentage)
}

var (
	benchmarkSizingKeysMu sync.Mutex
	benchmarkSizingKeys   []string
)

func getBenchmarkStringKeys(n int) []string {
	benchmarkSizingKeysMu.Lock()
	defer benchmarkSizingKeysMu.Unlock()
	if len(benchmarkSizingKeys) < n {
		keys := make([]string, n)
		copy(keys, benchmarkSizingKeys)
		for i := len(benchmarkSizingKeys); i < n; i++ {
			keys[i] = benchmarkKeyPrefix + strconv.Itoa(i)
		}
		benchmarkSizingKeys = keys
	}
	return benchmarkSizingKeys[:n]
}

var benchmarkSizingCases = []struct {
	name           string
	readPercentage int
}{
	{"reads=100%", 100},
	{"reads=90%", 90},
	{"reads=75%", 75},
}

var benchmarkSizingEntries = []int{16, 1_000, 100_000}

// BenchmarkMapSizing benchmarks xsync.Map[string, int] across small, medium,
// and large working sets without WithPresize so both maps grow naturally.
func BenchmarkMapSizing(b *testing.B) {
	for _, numEntries := range benchmarkSizingEntries {
		keys := getBenchmarkStringKeys(numEntries)
		for _, bc := range benchmarkSizingCases {
			b.Run("entries="+strconv.Itoa(numEntries)+"/"+bc.name, func(b *testing.B) {
				m := NewMap[string, int]()
				for i := range numEntries {
					m.Store(strings.Clone(keys[i]), i)
				}
				b.ResetTimer()
				benchmarkMapStringKeysN(b, keys, func(k string) (int, bool) {
					return m.Load(k)
				}, func(k string, v int) {
					m.Store(k, v)
				}, func(k string) {
					m.Delete(k)
				}, bc.readPercentage)
			})
		}
	}
}

// BenchmarkMapStandardSizing mirrors BenchmarkMapSizing for sync.Map.
func BenchmarkMapStandardSizing(b *testing.B) {
	for _, numEntries := range benchmarkSizingEntries {
		keys := getBenchmarkStringKeys(numEntries)
		for _, bc := range benchmarkSizingCases {
			b.Run("entries="+strconv.Itoa(numEntries)+"/"+bc.name, func(b *testing.B) {
				var m sync.Map
				for i := range numEntries {
					m.Store(strings.Clone(keys[i]), i)
				}
				b.ResetTimer()
				benchmarkMapStringKeysN(b, keys, func(k string) (int, bool) {
					v, ok := m.Load(k)
					if ok {
						return v.(int), true
					}
					return 0, false
				}, func(k string, v int) {
					m.Store(k, v)
				}, func(k string) {
					m.Delete(k)
				}, bc.readPercentage)
			})
		}
	}
}

func BenchmarkMapInt_NoWarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		if bc.readPercentage == 100 {
			// This benchmark doesn't make sense without a warm-up.
			continue
		}
		b.Run(bc.name, func(b *testing.B) {
			m := NewMap[int, int]()
			benchmarkMapIntKeys(b, func(k int) (int, bool) {
				return m.Load(k)
			}, func(k int, v int) {
				m.Store(k, v)
			}, func(k int) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

func BenchmarkMapInt_WarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		b.Run(bc.name, func(b *testing.B) {
			m := NewMap[int, int](WithPresize(benchmarkNumEntries))
			for i := range benchmarkNumEntries {
				m.Store(i, i)
			}
			b.ResetTimer()
			benchmarkMapIntKeys(b, func(k int) (int, bool) {
				return m.Load(k)
			}, func(k int, v int) {
				m.Store(k, v)
			}, func(k int) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

func BenchmarkIntMapStandard_NoWarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		if bc.readPercentage == 100 {
			// This benchmark doesn't make sense without a warm-up.
			continue
		}
		b.Run(bc.name, func(b *testing.B) {
			var m sync.Map
			benchmarkMapIntKeys(b, func(k int) (value int, ok bool) {
				v, ok := m.Load(k)
				if ok {
					return v.(int), ok
				} else {
					return 0, false
				}
			}, func(k int, v int) {
				m.Store(k, v)
			}, func(k int) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

// This is a nice scenario for sync.Map since a lot of updates
// will hit the readOnly part of the map.
func BenchmarkIntMapStandard_WarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		b.Run(bc.name, func(b *testing.B) {
			var m sync.Map
			for i := range benchmarkNumEntries {
				m.Store(i, i)
			}
			b.ResetTimer()
			benchmarkMapIntKeys(b, func(k int) (value int, ok bool) {
				v, ok := m.Load(k)
				if ok {
					return v.(int), ok
				} else {
					return 0, false
				}
			}, func(k int, v int) {
				m.Store(k, v)
			}, func(k int) {
				m.Delete(k)
			}, bc.readPercentage)
		})
	}
}

func BenchmarkIntMapRWMutex_WarmUp(b *testing.B) {
	for _, bc := range benchmarkCases {
		b.Run(bc.name, func(b *testing.B) {
			var mu sync.RWMutex
			m := make(map[int]int, benchmarkNumEntries)
			for i := range benchmarkNumEntries {
				m[i] = i
			}
			b.ResetTimer()
			benchmarkMapIntKeys(b, func(k int) (int, bool) {
				mu.RLock()
				v, ok := m[k]
				mu.RUnlock()
				return v, ok
			}, func(k int, v int) {
				mu.Lock()
				m[k] = v
				mu.Unlock()
			}, func(k int) {
				mu.Lock()
				delete(m, k)
				mu.Unlock()
			}, bc.readPercentage)
		})
	}
}

func benchmarkMapIntKeys(
	b *testing.B,
	loadFn func(k int) (int, bool),
	storeFn func(k int, v int),
	deleteFn func(k int),
	readPercentage int,
) {
	runParallel(b, func(pb *testing.PB) {
		// convert percent to permille to support 99% case
		storeThreshold := 10 * readPercentage
		deleteThreshold := 10*readPercentage + ((1000 - 10*readPercentage) / 2)
		for pb.Next() {
			op := int(Cheaprand() % 1000)
			i := int(Cheaprand() % benchmarkNumEntries)
			if op >= deleteThreshold {
				deleteFn(i)
			} else if op >= storeThreshold {
				storeFn(i, i)
			} else {
				loadFn(i)
			}
		}
	})
}

// benchmarkMapAlignBucketCounts straddle the [16, 512) bucket window where
// make([]bucketPadded, n) gets prefixed by the 8-byte malloc header, leaving
// the slice base at offset 8 (mod 64) so each bucket straddles two cache lines.
// See the bucket struct field-order comment in map.go.
var benchmarkMapAlignBucketCounts = []int{32, 64, 128, 256, 512, 1024}

// newAlignBenchMap returns a grow-only Map[int, int] whose table contains
// exactly targetBuckets root buckets, pre-populated to ~50% load factor. All
// numEntries keys are present, so writes overwrite in place and the table never
// resizes out of the targeted bucket count.
func newAlignBenchMap(b *testing.B, targetBuckets int) (m *Map[int, int], numEntries int) {
	// sizeHint that resolves to exactly targetBuckets root buckets.
	sizeHint := int(float64(targetBuckets) * EntriesPerMapBucket * MapLoadFactor)
	m = NewMap[int, int](WithPresize(sizeHint), WithGrowOnly())
	if rb := m.Stats().RootBuckets; rb != targetBuckets {
		b.Fatalf("got %d root buckets, want %d", rb, targetBuckets)
	}
	numEntries = targetBuckets * EntriesPerMapBucket / 2 // ~50% load factor
	for i := range numEntries {
		m.Store(i, i)
	}
	if rb := m.Stats().RootBuckets; rb != targetBuckets {
		b.Fatalf("table resized to %d root buckets during warm-up, want %d", rb, targetBuckets)
	}
	return m, numEntries
}

// BenchmarkMapAlign_Write measures concurrent Store throughput into a table
// with a fixed root-bucket count. Every key already exists, so stores overwrite
// in place and the table never resizes; this isolates the per-bucket mutex
// write and exposes false sharing between adjacent buckets when the buckets
// slice is not cache-line aligned.
func BenchmarkMapAlign_Write(b *testing.B) {
	for _, n := range benchmarkMapAlignBucketCounts {
		b.Run("buckets="+strconv.Itoa(n), func(b *testing.B) {
			m, numEntries := newAlignBenchMap(b, n)
			runParallel(b, func(pb *testing.PB) {
				for pb.Next() {
					m.Store(int(Cheaprand()%uint32(numEntries)), 1)
				}
			})
		})
	}
}

// BenchmarkMapAlign_Mixed measures a 90% Load / 10% Store workload against a
// fixed root-bucket count. It exposes the writer-invalidates-reader pattern: a
// writer on bucket[i] shoots down the cache line that a concurrent reader of
// bucket[i+1] is touching when the two buckets share a cache line.
func BenchmarkMapAlign_Mixed(b *testing.B) {
	for _, n := range benchmarkMapAlignBucketCounts {
		b.Run("buckets="+strconv.Itoa(n), func(b *testing.B) {
			m, numEntries := newAlignBenchMap(b, n)
			runParallel(b, func(pb *testing.PB) {
				for pb.Next() {
					i := int(Cheaprand() % uint32(numEntries))
					if Cheaprand()%10 == 0 {
						m.Store(i, 1)
					} else {
						m.Load(i)
					}
				}
			})
		})
	}
}

func BenchmarkMapRange(b *testing.B) {
	m := NewMap[string, int](WithPresize(benchmarkNumEntries))
	for i := range benchmarkNumEntries {
		m.Store(benchmarkKeys[i], i)
	}
	b.ResetTimer()
	runParallel(b, func(pb *testing.PB) {
		foo := 0
		for pb.Next() {
			m.Range(func(key string, value int) bool {
				foo++
				return true
			})
			_ = foo
		}
	})
}

func BenchmarkMapRangeRelaxed(b *testing.B) {
	m := NewMap[string, int](WithPresize(benchmarkNumEntries))
	for i := range benchmarkNumEntries {
		m.Store(benchmarkKeys[i], i)
	}
	b.ResetTimer()
	runParallel(b, func(pb *testing.PB) {
		foo := 0
		for pb.Next() {
			m.RangeRelaxed(func(key string, value int) bool {
				foo++
				return true
			})
			_ = foo
		}
	})
}

func BenchmarkMapStandardRange(b *testing.B) {
	var m sync.Map
	for i := range benchmarkNumEntries {
		m.Store(benchmarkKeys[i], i)
	}
	b.ResetTimer()
	runParallel(b, func(pb *testing.PB) {
		foo := 0
		for pb.Next() {
			m.Range(func(key, value any) bool {
				foo++
				return true
			})
			_ = foo
		}
	})
}

func measureMapHeapBytes(numMaps int, build func() any) float64 {
	runtime.GC()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	maps := make([]any, numMaps)
	for i := range numMaps {
		maps[i] = build()
	}

	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(maps)

	sliceBytes := uint64(numMaps) * uint64(unsafe.Sizeof(any(nil)))
	if after.HeapAlloc <= before.HeapAlloc+sliceBytes {
		return 0
	}
	return float64(after.HeapAlloc-before.HeapAlloc-sliceBytes) / float64(numMaps)
}

// BenchmarkMapMemoryFootprint measures live retained heap bytes per map after
// GC for xsync.Map and sync.Map across empty, small, medium, and large maps.
// Run with -benchtime=1x for a quick snapshot.
func BenchmarkMapMemoryFootprint(b *testing.B) {
	sizes := []struct {
		entries int
		numMaps int
	}{
		{0, 1000},
		{16, 1000},
		{1_000, 100},
		{100_000, 4},
	}

	for _, s := range sizes {
		keys := getBenchmarkStringKeys(s.entries)
		sizeLabel := "entries=" + strconv.Itoa(s.entries)

		b.Run("impl=xsync/key=string/"+sizeLabel, func(b *testing.B) {
			for b.Loop() {
				bytesPerMap := measureMapHeapBytes(s.numMaps, func() any {
					m := NewMap[string, int]()
					for i := range s.entries {
						m.Store(keys[i], i)
					}
					return m
				})
				b.ReportMetric(bytesPerMap, "heap-B/map")
			}
			runtime.KeepAlive(keys)
		})

		b.Run("impl=std/key=string/"+sizeLabel, func(b *testing.B) {
			for b.Loop() {
				bytesPerMap := measureMapHeapBytes(s.numMaps, func() any {
					var m sync.Map
					for i := range s.entries {
						m.Store(keys[i], i)
					}
					return &m
				})
				b.ReportMetric(bytesPerMap, "heap-B/map")
			}
			runtime.KeepAlive(keys)
		})

		b.Run("impl=xsync/key=int/"+sizeLabel, func(b *testing.B) {
			for b.Loop() {
				bytesPerMap := measureMapHeapBytes(s.numMaps, func() any {
					m := NewMap[int, int]()
					for i := range s.entries {
						m.Store(i, i)
					}
					return m
				})
				b.ReportMetric(bytesPerMap, "heap-B/map")
			}
		})

		b.Run("impl=std/key=int/"+sizeLabel, func(b *testing.B) {
			for b.Loop() {
				bytesPerMap := measureMapHeapBytes(s.numMaps, func() any {
					var m sync.Map
					for i := range s.entries {
						m.Store(i, i)
					}
					return &m
				})
				b.ReportMetric(bytesPerMap, "heap-B/map")
			}
		})
	}
}

// Benchmarks noop performance of Compute
func BenchmarkMapCompute(b *testing.B) {
	tests := []struct {
		Name string
		Op   ComputeOp
	}{
		{
			Name: "UpdateOp",
			Op:   UpdateOp,
		},
		{
			Name: "CancelOp",
			Op:   CancelOp,
		},
	}
	for _, test := range tests {
		b.Run("op="+test.Name, func(b *testing.B) {
			m := NewMap[struct{}, bool]()
			m.Store(struct{}{}, true)
			for b.Loop() {
				m.Compute(struct{}{}, func(oldValue bool, loaded bool) (newValue bool, op ComputeOp) {
					return oldValue, test.Op
				})
			}
		})
	}
}

func BenchmarkMapComputeRange(b *testing.B) {
	impls := []struct {
		name            string
		useComputeRange bool
	}{
		{"compute-range", true},
		{"range-nested-compute", false},
	}
	ops := []struct {
		name string
		op   ComputeOp
	}{
		{"UpdateOp", UpdateOp},
		{"CancelOp", CancelOp},
		{"DeleteOp", DeleteOp},
	}
	for _, impl := range impls {
		for _, test := range ops {
			b.Run("impl="+impl.name+"/op="+test.name, func(b *testing.B) {
				newMap := func() *Map[string, int] {
					m := NewMap[string, int](WithPresize(benchmarkNumEntries))
					for i := range benchmarkNumEntries {
						m.Store(benchmarkKeys[i], i)
					}
					return m
				}
				m := newMap()
				computeRangeFn := func(key string, value int) (int, ComputeOp) {
					switch test.op {
					case UpdateOp:
						return value + 1, UpdateOp
					case DeleteOp:
						return 0, DeleteOp
					default:
						return value, CancelOp
					}
				}
				rangeFn := func(key string, value int) bool {
					m.Compute(key, func(oldValue int, loaded bool) (int, ComputeOp) {
						if !loaded {
							return oldValue, CancelOp
						}
						return computeRangeFn(key, oldValue)
					})
					return true
				}
				b.ReportAllocs()
				for b.Loop() {
					if test.op == DeleteOp {
						m = newMap()
					}
					if impl.useComputeRange {
						m.ComputeRange(computeRangeFn)
					} else {
						m.Range(rangeFn)
					}
				}
			})
		}
	}
}

func BenchmarkMapParallelRehashing(b *testing.B) {
	tests := []struct {
		name       string
		goroutines int
		numEntries int
	}{
		{"1goroutine_10M", 1, 10_000_000},
		{"4goroutines_10M", 4, 10_000_000},
		{"8goroutines_10M", 8, 10_000_000},
	}
	for _, test := range tests {
		b.Run(test.name, func(b *testing.B) {
			for b.Loop() {
				m := NewMap[int, int]()

				var wg sync.WaitGroup
				entriesPerGoroutine := test.numEntries / test.goroutines

				start := time.Now()

				for g := 0; g < test.goroutines; g++ {
					wg.Add(1)
					go func(goroutineID int) {
						defer wg.Done()
						base := goroutineID * entriesPerGoroutine
						for j := range entriesPerGoroutine {
							key := base + j
							m.Store(key, key)
						}
					}(g)
				}

				wg.Wait()
				duration := time.Since(start)

				b.ReportMetric(float64(test.numEntries)/duration.Seconds(), "entries/s")

				finalSize := m.Size()
				if finalSize != test.numEntries {
					b.Fatalf("Expected size %d, got %d", test.numEntries, finalSize)
				}

				stats := m.Stats()
				if stats.TotalGrowths == 0 {
					b.Error("Expected at least one table growth during rehashing")
				}
			}
		})
	}
}

func BenchmarkMapDeleteMatching(b *testing.B) {
	tests := []struct {
		name          string
		numEntries    int
		deletePercent int
	}{
		{"entries=1000_delete=10%", 1000, 10},
		{"entries=1000_delete=50%", 1000, 50},
		{"entries=1000_delete=100%", 1000, 100},
		{"entries=100000_delete=10%", 100000, 10},
		{"entries=100000_delete=50%", 100000, 50},
		{"entries=100000_delete=100%", 100000, 100},
		{"entries=1000000_delete=10%", 1000000, 10},
		{"entries=1000000_delete=50%", 1000000, 50},
		{"entries=1000000_delete=100%", 1000000, 100},
	}
	for _, test := range tests {
		b.Run(test.name, func(b *testing.B) {
			for b.Loop() {
				m := NewMap[int, int](WithPresize(test.numEntries))
				for i := range test.numEntries {
					m.Store(i, i)
				}
				threshold := test.numEntries * test.deletePercent / 100
				m.DeleteMatching(func(key int, value int) (del, stop bool) {
					return key < threshold, false
				})
			}
		})
	}
}

func BenchmarkMapRangeDelete(b *testing.B) {
	tests := []struct {
		name          string
		numEntries    int
		deletePercent int
	}{
		{"entries=1000_delete=10%", 1000, 10},
		{"entries=1000_delete=50%", 1000, 50},
		{"entries=1000_delete=100%", 1000, 100},
		{"entries=100000_delete=10%", 100000, 10},
		{"entries=100000_delete=50%", 100000, 50},
		{"entries=100000_delete=100%", 100000, 100},
		{"entries=1000000_delete=10%", 1000000, 10},
		{"entries=1000000_delete=50%", 1000000, 50},
		{"entries=1000000_delete=100%", 1000000, 100},
	}
	for _, test := range tests {
		b.Run(test.name, func(b *testing.B) {
			for b.Loop() {
				m := NewMap[int, int](WithPresize(test.numEntries))
				for i := range test.numEntries {
					m.Store(i, i)
				}
				threshold := test.numEntries * test.deletePercent / 100
				m.Range(func(key int, value int) bool {
					if key < threshold {
						m.Delete(key)
					}
					return true
				})
			}
		})
	}
}
