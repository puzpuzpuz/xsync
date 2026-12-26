[![GoDoc reference](https://img.shields.io/badge/godoc-reference-blue.svg)](https://pkg.go.dev/github.com/puzpuzpuz/xsync/v4)
[![codecov](https://codecov.io/gh/puzpuzpuz/xsync/branch/main/graph/badge.svg)](https://codecov.io/gh/puzpuzpuz/xsync)

# xsync

Zero-dependency, generic concurrent data structures for Go. Aims to provide more scalable, cache-friendly alternatives to primitives from the standard `sync` package and channels.

Covered with concurrent stress tests following the approach described [here](https://puzpuzpuz.dev/testing-concurrent-code-for-fun-and-profit).

## At a Glance

| Type | Replaces / Complements | Best For |
| --- | --- | --- |
| [`Map`](#map) | `sync.Map`, `sync.RWMutex` + `map` | High-throughput generic concurrent hash map (`Compute`, `LoadOrCompute`, `DeleteMatching`, `Size`, `All`, `RangeRelaxed`) |
| [`Counter`](#counter) | `atomic.Int64` | High-contention `int64` counters updated concurrently by many goroutines (`LongAdder`-style striped counter) |
| [`RBMutex`](#rbmutex) | `sync.RWMutex` | Heavily read-biased critical sections on multicore machines (BRAVO algorithm) |
| [`MPMCQueue`](#mpmcqueue) | Buffered `chan` | Bounded multi-producer, multi-consumer ring buffer scaling across many cores |
| [`SPSCQueue`](#spscqueue) | Buffered `chan` | Low-latency bounded single-producer, single-consumer ring buffer |
| [`UMPSCQueue`](#umpscqueue) | Unbounded `chan` | Unbounded multi-producer, single-consumer queue for bursty workloads where producers must not block |
| [`Int32`, `Int64`, `Uint32`, `Uint64`, `Pointer`](#atomics) | `sync/atomic` types | Lock-free algorithms that need C++-style acquire/release and relaxed memory orderings |

## Benchmarks

For an up-to-date comparison of `xsync.Map` against Go's redesigned `HashTrieMap`-based `sync.Map` (introduced in Go 1.24) and `sync.RWMutex` + built-in `map` — including Go 1.27.5 benchmarks across integer and string keys, working-set sizes (`16`–`100,000`), concurrent `Range`, live heap footprint, API differences, and trade-offs — see **[`xsync.Map` vs. `sync.Map`](SYNC_MAP_COMPARISON.md)**:

- **Point operations (`Load` / `Store` / `Delete`):** `xsync.Map` is **1.3x–2.4x faster** than `sync.Map` on string keys (geomean **1.57x**) and **1.6x–2.6x faster** on integer keys (geomean **1.89x**), widening to **2.0x–2.2x** on 100k-entry reads, with **~3x–4x fewer write allocations** (`B/op`).
- **Live heap memory:** `sync.Map` wins on empty/tiny maps (48 B vs. ~3.0 KB empty; 1.7–2.0 KB vs. 3.3–3.4 KB at 16 entries), while `xsync.Map` uses **2.2x–3.2x less live heap** for populated maps (3.9–4.7 MB vs. 12.6–13.4 MB at 100k entries).
- **Concurrent iteration:** Lock-free `sync.Map.Range` scales better than bucket-locked `xsync.Map.Range` at 4–24 CPUs, while lock-free `xsync.Map.RangeRelaxed` is **2.2x–2.6x faster** than `sync.Map.Range` at all core counts.
- **vs. `sync.RWMutex` + `map`:** `RWMutex` + `map` is competitive at 1 CPU, but degrades sharply at 2–24 CPUs (up to **19.4x slower** than `xsync.Map` on string reads at 24 CPUs).

Historical 64-core multicore scaling benchmarks (xsync v2.3.1 on Go 1.19, covering `Counter`, `RBMutex`, `MPMCQueue`, and `Map`) may be found in [BENCHMARKS.md](BENCHMARKS.md). I'd like to thank [@felixge](https://github.com/felixge) who kindly ran those benchmarks on a beefy multicore machine.

Also, a non-scientific, unfair benchmark comparing Java's [j.u.c.ConcurrentHashMap](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/util/concurrent/ConcurrentHashMap.html) and `xsync.Map` is available [here](https://puzpuzpuz.dev/concurrent-map-in-go-vs-java-yet-another-meaningless-benchmark).

## Adoption

`xsync` is used in production Go projects including [Datadog `dd-trace-go`](https://github.com/DataDog/dd-trace-go), [MinIO](https://github.com/minio/minio), and [`kcp-go`](https://github.com/xtaci/kcp-go). Apart from direct library dependencies, `xsync` data structures can also be met in-code in other libraries like the [Otter](https://github.com/maypok86/otter/blob/8c526307556486ea0337280a4211135720bc29cc/internal/hashmap/map.go) caching library.

## Usage

Install the latest major version (`v4`):

```bash
go get github.com/puzpuzpuz/xsync/v4
```

Import it with the `/v4` suffix:

```go
import (
	"github.com/puzpuzpuz/xsync/v4"
)
```

Minimal required Go version is **1.24**. The module has **zero external dependencies**.

*Note for pre-v4 users*: the main change between v3 and v4 is removal of non-generic data structures and some improvements in `Map` API. The old `*Of` types are kept as type aliases for the renamed data structures to simplify the migration, e.g. `MapOf` is an alias for `Map`. While the API has some breaking changes, the migration should be trivial: see [Migrating from xsync v3](https://pkg.go.dev/github.com/puzpuzpuz/xsync/v4#hdr-Migrating_from_xsync_v3) in the package documentation for the list of changes.

All data structures must be created with their `New*` functions and must not be copied after first use. Apart from `RBMutex` and the [atomics](#atomics), their zero values are not usable. Most methods of a zero `Map`, `Counter` or queue panic, but some don't: for example, `TryDequeue` of a zero `SPSCQueue` always reports an empty queue.

### Map

A `Map` is a concurrent hash table-based map. It follows the interface of `sync.Map` with a number of valuable extensions like `Compute`, `LoadOrCompute`, `DeleteMatching`, `Size`, and `All`. See [`xsync.Map` vs. `sync.Map`](SYNC_MAP_COMPARISON.md) for a detailed performance, memory, API, and trade-off comparison against modern Go's `HashTrieMap`-based `sync.Map`.

```go
m := xsync.NewMap[string, string]()
m.Store("foo", "bar")
v, ok := m.Load("foo")
s := m.Size()
```

Unlike `sync.Map`, a `Map` must be created with `NewMap` since its zero value is not usable. Other than that, `Swap` of `sync.Map` is replaced with `LoadAndStore`, while `CompareAndSwap` and `CompareAndDelete` are covered by `Compute`. Notice that for a missing key `LoadAndStore` returns the given value, not `nil` like `Swap` does, so check the `loaded` result to tell if there was an existing value.

`Compute` runs an atomic read-modify-write operation on the value for a key. The function passed to it returns `UpdateOp`, `DeleteOp` or `CancelOp` to tell what to do with the entry:

```go
m := xsync.NewMap[string, int]()
// increment the counter stored under the key;
// oldValue is zero if the key is not present
m.Compute("foo", func(oldValue int, loaded bool) (newValue int, op xsync.ComputeOp) {
	return oldValue + 1, xsync.UpdateOp
})
```

`LoadOrCompute` returns the value for a key, computing and storing it first if the key is missing. If multiple goroutines request the same missing key at once, the value is not computed over and over: as soon as one of them stores a value, the rest get it without calling their functions:

```go
v, loaded := m.LoadOrCompute("bar", func() (newValue int, cancel bool) {
	return 42, false
})
```

The functions passed to `Compute`, `LoadOrCompute` and `DeleteMatching` are called while a part of the map is locked. They must be short, and they must not modify or iterate the same map, as that leads to a deadlock.

`Map` uses a modified version of Cache-Line Hash Table (CLHT) data structure: https://github.com/LPD-EPFL/CLHT

CLHT is built around the idea of organizing the hash table in cache-line-sized buckets, so that on all modern CPUs update operations complete with minimal cache-line transfer. Also, `Load` operations are obstruction-free and involve no writes to shared memory, hence no mutexes or any other sort of locks. Due to this design, in all considered point-operation scenarios `Map` outperforms `sync.Map`. `Map` also uses cooperative parallel rehashing: this means that the goroutines executing write operations may participate in a concurrent rehashing instead of waiting for it to finish.

Apart from CLHT, `Map` borrows ideas from Java's `j.u.c.ConcurrentHashMap` (immutable K/V pair structs instead of atomic snapshots) and C++'s `absl::flat_hash_map` a.k.a. SwissTable (meta memory and SWAR-based lookups).

`Map` uses the built-in Go hash function which has DDOS protection. It uses `maphash.Comparable` as the default hash function (with an inline fast path for integer keys). This means that each map instance gets its own seed number and the hash function uses that seed for hash code calculation.

Besides the `Range` and `All` methods available for map iteration, there is also `ToPlainMap` utility function to convert a `Map` to a built-in Go `map`:

```go
m := xsync.NewMap[int, int]()
m.Store(42, 42)
pm := xsync.ToPlainMap(m)
```

For bulk conditional deletions, `DeleteMatching` can be used. This method is handy in caching use cases when it's necessary to delete stale entries:

```go
m.DeleteMatching(func(key int, value int) (delete, stop bool) {
	return key%2 == 0, false // delete even keys
})
```

For high-performance iteration, `RangeRelaxed` (and `AllRelaxed` for Go 1.23+ iterators) can be used. Unlike `Range`, it is lock-free. However, it has relaxed consistency: the same key may be visited more than once if it is concurrently deleted and re-inserted during the iteration.

```go
m.RangeRelaxed(func(key int, value int) bool {
	// process entry
	return true // continue iteration
})
```

### Counter

A `Counter` is a striped `int64` counter inspired by the `j.u.c.a.LongAdder` class from the Java standard library.

```go
c := xsync.NewCounter()
// increment and decrement the counter
c.Inc()
c.Dec()
// add an arbitrary delta
c.Add(10)
// read the current value
v := c.Value()
```

Works better in comparison with a single atomically updated `int64` counter in high contention scenarios.

### RBMutex

A `RBMutex` is a reader-biased reader/writer mutual exclusion lock. The lock can be held by many readers or a single writer.

```go
mu := xsync.NewRBMutex()
// reader lock calls return a token
t := mu.RLock()
// the token must be later used to unlock the mutex
mu.RUnlock(t)
// writer locks are the same as in sync.RWMutex
mu.Lock()
mu.Unlock()
```

Make sure to create the mutex with `NewRBMutex`: the zero value is a valid mutex, but its readers never take the fast path, so it's no faster than `sync.RWMutex`. The token returned by `RLock` may be `nil`; pass it to `RUnlock` anyway.

`RBMutex` is based on a modified version of BRAVO (Biased Locking for Reader-Writer Locks) algorithm: https://arxiv.org/pdf/1810.01553.pdf

The idea of the algorithm is to build on top of an existing reader-writer mutex and introduce a fast path for readers. On the fast path, reader lock attempts are sharded over an internal array based on the reader identity (a token in the case of Go). This means that readers do not contend over a single atomic counter like it's done in, say, `sync.RWMutex` allowing for better scalability in terms of cores.

Hence, by design `RBMutex` is a specialized mutex for scenarios, such as caches, where the vast majority of locks are acquired by readers and write lock acquire attempts are infrequent. In such scenarios, `RBMutex` should perform better than `sync.RWMutex` on large multicore machines.

`RBMutex` extends `sync.RWMutex` internally and uses it as the "reader bias disabled" fallback, so the same semantics apply. The only noticeable difference is in the reader tokens returned from the `RLock`/`RUnlock` methods.

Apart from blocking methods, `RBMutex` also has methods for optimistic locking:

```go
mu := xsync.NewRBMutex()
if locked, t := mu.TryRLock(); locked {
	// critical reader section...
	mu.RUnlock(t)
}
if mu.TryLock() {
	// critical writer section...
	mu.Unlock()
}
```

Call `RUnlock` only after a successful `TryRLock`. The token of a successful call may be `nil`, so check the returned flag, not the token.

### MPMCQueue

A `MPMCQueue` is a bounded multi-producer multi-consumer concurrent queue.

```go
// capacity is rounded up to the next power of 2 (1000 -> 1024)
q := xsync.NewMPMCQueue[string](1000)
// producer optimistically inserts an item into the queue
// optimistic insertion attempt; doesn't block
inserted := q.TryEnqueue("bar")
// consumer obtains an item from the queue
// optimistic obtain attempt; doesn't block
item, ok := q.TryDequeue() // string
```

The queue is based on the algorithm from the [MPMCQueue](https://github.com/rigtorp/MPMCQueue) C++ library which in its turn references D.Vyukov's [MPMC queue](https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue). According to the following [classification](https://www.1024cores.net/home/lock-free-algorithms/queues), the queue is array-based, fails on overflow, provides causal FIFO, has blocking producers and consumers (in terms of the forward progress guarantees; the queue methods themselves never block).

The idea of the algorithm is to allow parallelism for concurrent producers and consumers by introducing the notion of tickets, i.e. values of two counters, one per producers/consumers. An atomic increment of one of those counters is the only noticeable contention point in queue operations. The rest of the operation avoids contention on writes thanks to the turn-based read/write access for each of the queue items.

In essence, `MPMCQueue` is a specialized queue for scenarios where there are multiple concurrent producers and consumers of a single queue running on a large multicore machine.

To get the optimal performance, you may want to set the queue size to be large enough, say, an order of magnitude greater than the number of producers/consumers, to allow producers and consumers to progress with their queue operations in parallel most of the time.

Other than that, make sure to implement proper back-off strategy to handle failed optimistic operation attempts. The most basic back-off would be calling `runtime.Gosched()`.

Notice that an attempt may fail not only because the queue is full or empty, but also because of a race with a concurrent operation. This means that a failed `TryEnqueue` call alone doesn't tell that the queue is full, so the call should be retried:

```go
for !q.TryEnqueue("bar") {
	runtime.Gosched()
}
```

On amd64, a queue created with `NewMPMCQueueAcqRel` is faster, but has a weaker memory ordering. See [below](#acquirerelease-queues) for the details.

### SPSCQueue

A `SPSCQueue` is a bounded single-producer single-consumer concurrent queue. This means that not more than a single goroutine must be publishing items to the queue while not more than a single goroutine must be consuming those items.

```go
q := xsync.NewSPSCQueue[string](1024)
// producer inserts an item into the queue
// optimistic insertion attempt; doesn't block
inserted := q.TryEnqueue("bar")
// consumer obtains an item from the queue
// optimistic obtain attempt; doesn't block
item, ok := q.TryDequeue() // string
```

The queue is based on the data structure from this [article](https://rigtorp.se/ringbuffer). The idea is to reduce the CPU cache coherency traffic by keeping cached copies of read and write indexes used by producer and consumer respectively.

Make sure to implement proper back-off strategy to handle failed optimistic operation attempts. The most basic back-off would be calling `runtime.Gosched()`.

#### Acquire/release queues

`NewSPSCQueueAcqRel` and `NewMPMCQueueAcqRel` create queues that use acquire/release memory ordering instead of the sequentially consistent one:

```go
q := xsync.NewSPSCQueueAcqRel[string](1024)
```

Such queues avoid a full memory barrier in each successful operation on amd64. On other platforms, there is no difference at the moment.

An item and everything written before it was enqueued are still visible to the goroutine that dequeues it, so nothing changes for goroutines that simply poll the queue. The difference is that `TryEnqueue` and `TryDequeue` may return before other goroutines can see their effect. This breaks the code that updates the queue and then checks another variable, e.g. to wake up a sleeping consumer:

```go
// producer; the consumer sets the flag, then calls TryDequeue and
// goes to sleep if the queue is empty
q.TryEnqueue("bar")
if sleeping.Load() { // may be false, while the consumer doesn't see the item yet
	wakeUp()
}
```

Use `NewSPSCQueue` and `NewMPMCQueue` in such cases or if in doubt.

### UMPSCQueue

A `UMPSCQueue` is an unbounded multi-producer single-consumer concurrent queue. This means that multiple goroutines can publish items to the queue while not more than a single goroutine must be consuming those items. Unlike bounded queues, this one puts no limit to the queue capacity.

```go
q := xsync.NewUMPSCQueue[string]()
// producer inserts an item into the queue; doesn't block
// safe to invoke from multiple goroutines
q.Enqueue("bar")
// consumer obtains an item from the queue; blocks if the queue is empty
// must be called from a single goroutine
item := q.Dequeue() // string
```

`Dequeue` can't be interrupted: there is no way to close the queue. To stop the consumer goroutine, enqueue a special item that tells it to exit.

`UMPSCQueue` is meant to serve as a replacement for a channel. However, crucially, it has infinite capacity. This is a very bad idea in many cases as it means that it never exhibits backpressure. In other words, if nothing is consuming elements from the queue, it will eventually consume all available memory and crash the process. However, there are also cases where this is desired behavior as it means the queue will dynamically allocate more memory to store temporary bursts, allowing producers to never block while the consumer catches up.

The backing data structure is represented as a singly linked list of large segments. Each segment is a slice of `T` along with a corresponding `sync.WaitGroup` for each index. Producers use an atomic counter to determine the unique index in the segment where they will write their value, and mark the corresponding wait group as done after having written the value. The consumer simply keeps track of the index it wants to read and waits for the corresponding wait group to complete. Neither operation acquires a lock and therefore performs quite well under highly contentious loads.

Note however that because no locks are acquired, it is unsafe for multiple goroutines to consume from the queue. Consumers must explicitly synchronize between themselves. This allows setups with a single consumer to never acquire a lock, significantly speeding up consumption.

### Atomics

`Int32`, `Int64`, `Uint32`, `Uint64` and `Pointer` are atomics with C++-style memory orderings. Along with the sequentially consistent operations of their `sync/atomic` counterparts, they have `LoadAcquire`, `LoadRelaxed`, `StoreRelease` and `StoreRelaxed` methods. The zero values are ready to use.

```go
var (
	data  string
	ready xsync.Uint32
)
// writer goroutine
data = "foo"
ready.StoreRelease(1)
// reader goroutine
if ready.LoadAcquire() == 1 {
	fmt.Println(data) // prints foo
}
```

These types are meant for the authors of lock-free algorithms. If in doubt, use `sync/atomic`:

- Only the `StoreRelease` and `StoreRelaxed` methods on amd64 are faster than `sync/atomic`: they are compiled to a plain `MOV` instead of `XCHG`, which is a full memory barrier. On other platforms and in `-race` builds, all operations are the same as in `sync/atomic`.
- A load that follows `StoreRelease` may complete before other goroutines can see the stored value. Algorithms that store to one variable and then check another one, like "enqueue an item, then check if the consumer is sleeping", need `Store`.

## License

Licensed under Apache v2.
