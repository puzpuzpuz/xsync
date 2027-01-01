package xsync

import (
	"hash/maphash"
	"math"
	"sync"
	"testing"
	"unsafe"
)

func TestTransferNaNPreservesEntries(t *testing.T) {
	if maxResizeHelpers < 2 {
		t.Skip("parallel transfer requires multiple resize helpers")
	}

	for _, test := range []struct {
		name       string
		oldBuckets int
		newBuckets int
	}{
		{name: "grow", oldBuckets: 128, newBuckets: 256},
		{name: "shrink", oldBuckets: 256, newBuckets: 128},
	} {
		t.Run(test.name, func(t *testing.T) {
			const rounds = 8
			for range rounds {
				seed := maphash.MakeSeed()
				oldTable := newMapTable[float64, int](test.oldBuckets, seed)
				newTable := newMapTable[float64, int](test.newBuckets, seed)
				entryCount := test.oldBuckets * entriesPerMapBucket

				// Fill every source slot with a distinct NaN entry. Each entry is
				// placed using its insertion-time hash, while later transfer calls
				// will get a different hash for the same NaN.
				value := 0
				for bucketIdx := range oldTable.buckets {
					b := &oldTable.buckets[bucketIdx]
					for slot := range entriesPerMapBucket {
						for candidate := uint64(value); ; candidate++ {
							key := math.Float64frombits(0x7ff8000000000000 | candidate&0x0007fffffffffffff)
							hash := maphash.Comparable(seed, key)
							if h1(hash)&uint64(test.oldBuckets-1) != uint64(bucketIdx) {
								continue
							}
							e := &entry[float64, int]{key: key, value: value}
							b.entries[slot] = unsafe.Pointer(e)
							b.meta = setByte(b.meta, h2(hash), slot)
							value++
							break
						}
					}
				}

				// Multiple helpers share resizeIdx in production. Calling transfer
				// concurrently here exercises the same disjoint destination-bucket
				// ownership that makes destination locking unnecessary.
				m := new(Map[float64, int])
				workers := min(int(maxResizeHelpers)+1, 8)
				start := make(chan struct{})
				var wg sync.WaitGroup
				for range workers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						m.transfer(oldTable, newTable)
					}()
				}
				close(start)
				wg.Wait()

				// A lost or duplicated value means that two helpers disagreed about
				// the destination bucket and modified it concurrently.
				seen := make([]bool, entryCount)
				count := 0
				for i := range newTable.buckets {
					for b := &newTable.buckets[i]; b != nil; b = (*bucketPadded)(b.next) {
						for slot := range entriesPerMapBucket {
							if b.entries[slot] == nil {
								continue
							}
							e := (*entry[float64, int])(b.entries[slot])
							if e.value < 0 || e.value >= entryCount {
								t.Fatalf("invalid value %d", e.value)
							}
							if seen[e.value] {
								t.Fatalf("duplicate value %d", e.value)
							}
							seen[e.value] = true
							count++
						}
					}
				}
				if count != entryCount {
					t.Fatalf("copied %d entries, want %d", count, entryCount)
				}
				for value, ok := range seen {
					if !ok {
						t.Fatalf("value %d was lost", value)
					}
				}
			}
		})
	}
}
