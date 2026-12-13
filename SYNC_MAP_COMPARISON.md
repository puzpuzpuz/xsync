# `xsync.Map` vs. `sync.Map` (Go 1.24+ `HashTrieMap`)

Starting in **Go 1.24**, Go's standard library replaced the legacy two-map (`read` + mutex-guarded `dirty`) implementation of `sync.Map` with `internal/sync.HashTrieMap[any, any]`, a concurrent 16-way hash-trie. That rewrite dramatically improved `sync.Map` — eliminating warm-up stalls, adding prompt memory shrinking on deletes, and enabling multi-core scaling on mixed read/write workloads.

This page compares `xsync.Map` (v4) against the modern `HashTrieMap`-backed `sync.Map` on **Go 1.27.5** in both performance and API/design trade-offs.

---

## Executive Summary

- **Modern `sync.Map` is a huge leap over pre-1.24 Go.** Unlike the legacy implementation (see [BENCHMARKS.md](BENCHMARKS.md) on Go 1.19, where `sync.Map` degraded under concurrent writes), the `HashTrieMap`-based `sync.Map` scales well across cores on read-heavy and mixed workloads and has virtually no warm-up penalty.
- **`xsync.Map` is still 1.6x–2.6x faster across all benchmarked workloads** (geomean **1.89x** throughput / **-47% ns/op** across 42 benchmark cases, `p=0.002`), scales further under write contention at 12–24 CPUs, and allocates **~4x fewer bytes** in write-heavy workloads.
- **Beyond raw speed, the API and memory trade-offs differ significantly:** `xsync.Map` provides compile-time generics and a much richer atomic API (`Compute`, `LoadOrCompute`, `DeleteMatching`, `Size`, `All`, `RangeRelaxed`), while `sync.Map` is in the standard library, has a usable zero value, has a tiny footprint for empty/small maps, and grows/shrinks incrementally without table rehashing.

---

## Architecture Comparison

| Aspect | `xsync.Map[K, V]` | `sync.Map` (Go 1.24+) |
| --- | --- | --- |
| **Data structure** | Modified Cache-Line Hash Table (CLHT) with SWAR 7-bit metadata tags; 5 entries per 64-byte bucket | 16-way concurrent hash-trie (`internal/sync.HashTrieMap[any, any]`), 4 hash bits per level |
| **Type system** | Generic (`K comparable, V any`), no interface boxing | Untyped (`any` keys and values); boxes values into interfaces |
| **Read path** | Lock-free & obstruction-free; 1 flat table lookup + cache-line metadata scan | Lock-free atomic pointer traversal down trie levels (~3–4 hops for 1,000 keys) |
| **Write path** | Per-bucket `sync.Mutex`; allocates immutable `entry[K, V]` | Per-`indirect`-node `sync.Mutex`; allocates `entry[any, any]` and expands/prunes `indirect` nodes |
| **Resizing & shrinking** | Power-of-2 table growth/shrinking via cooperative parallel rehashing; shrinks when occupancy drops below 1/128 | Incremental node-by-node expansion; prunes empty `indirect` nodes immediately on delete |
| **Hashing** | Fast inline integer hash (`hashUint64`) for integer keys; `maphash.Comparable` for all other types (per-map random seed) | Runtime type hasher via function pointer (per-map random seed) |
| **Empty map footprint** | ~2.7 KB upfront (32 buckets × 64 B + 8 counter stripes × 64 B + struct metadata) | ~48 bytes (0 heap allocations until first write) |

---

## Performance Comparison

### Benchmark Setup

- **Go version:** `go1.27.5 linux/amd64`
- **CPU:** AMD Ryzen 9 7900 (12 physical cores / 24 hardware threads)
- **Workload:** Existing `xsync` benchmarks (`BenchmarkMapInt_*` vs. `BenchmarkIntMapStandard_*` in [map_test.go](map_test.go)) operating on a 1,000-entry `[int, int]` key space with uniform random keys.
  - `reads=100%`: 100% `Load`
  - `reads=99%`: 99% `Load`, 0.5% `Store`, 0.5% `Delete`
  - `reads=90%`: 90% `Load`, 5% `Store`, 5% `Delete`
  - `reads=75%`: 75% `Load`, 12.5% `Store`, 12.5% `Delete`
  - **WarmUp:** Map is pre-populated with 1,000 entries before timing (`xsync.Map` also uses `WithPresize(1000)`).
  - **NoWarmUp:** Map starts empty; neither map is presized.
- **Command:**
  ```bash
  go test -run='^$' -bench='^Benchmark(MapInt|IntMapStandard)_' -benchmem -cpu=1,2,4,8,12,24 -benchtime=500ms -count=6 -timeout=0
  ```
- Values below are **medians of 6 runs** analyzed with `benchstat`. Every `ns/op` and `ops/s` difference is statistically significant (`p = 0.002`). Lower `ns/op` (higher `ops/s`) is better.

### Geomean Summary (All 42 Cases)

| Metric | `sync.Map` | `xsync.Map` | Delta |
| --- | ---: | ---: | ---: |
| **ns/op (geomean)** | 7.45 ns/op | **3.95 ns/op** | **-46.97%** |
| **ops/s (geomean)** | 134.3M ops/s | **253.3M ops/s** | **+88.58% (1.89x)** |

### With Warm-Up (1,000 `[int, int]` Entries)

#### 100% Reads (100% Load)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **7.38** | 17.53 | 135.5 | 57.0 | **2.38x** |
| 2 | **3.69** | 8.78 | 270.8 | 113.8 | **2.38x** |
| 4 | **1.87** | 4.44 | 534.6 | 225.2 | **2.37x** |
| 8 | **0.98** | 2.32 | 1,024.7 | 430.4 | **2.38x** |
| 12 | **0.69** | 1.64 | 1,459.8 | 611.6 | **2.39x** |
| 24 | **0.59** | 1.33 | 1,700.4 | 749.9 | **2.27x** |

#### 99% Reads (99% Load, 0.5% Store, 0.5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **12.37** | 21.42 | 80.9 | 46.7 | **1.73x** |
| 2 | **6.27** | 10.97 | 159.4 | 91.2 | **1.75x** |
| 4 | **3.19** | 5.63 | 313.9 | 177.6 | **1.77x** |
| 8 | **1.83** | 3.28 | 545.4 | 304.6 | **1.79x** |
| 12 | **1.32** | 2.42 | 755.1 | 412.9 | **1.83x** |
| 24 | **0.96** | 1.97 | 1,039.2 | 506.7 | **2.05x** |

#### 90% Reads (90% Load, 5% Store, 5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **13.72** | 24.48 | 72.9 | 40.9 | **1.78x** |
| 2 | **7.67** | 13.67 | 130.4 | 73.2 | **1.78x** |
| 4 | **4.09** | 7.55 | 244.3 | 132.4 | **1.85x** |
| 8 | **3.18** | 5.41 | 314.1 | 184.7 | **1.70x** |
| 12 | **2.65** | 5.12 | 377.1 | 195.4 | **1.93x** |
| 24 | **2.13** | 4.89 | 469.6 | 204.6 | **2.30x** |

#### 75% Reads (75% Load, 12.5% Store, 12.5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **16.06** | 30.80 | 62.3 | 32.5 | **1.92x** |
| 2 | **9.45** | 17.67 | 105.8 | 56.6 | **1.87x** |
| 4 | **5.28** | 10.25 | 189.5 | 97.7 | **1.94x** |
| 8 | **4.68** | 8.87 | 213.6 | 112.8 | **1.89x** |
| 12 | **4.42** | 9.49 | 226.0 | 105.4 | **2.15x** |
| 24 | **3.51** | 9.21 | 285.3 | 108.6 | **2.63x** |

### Without Warm-Up (Empty Map Start, 1,000 `[int, int]` Key Space)

#### 99% Reads

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **13.47** | 21.75 | 74.3 | 46.0 | **1.61x** |
| 2 | **6.79** | 11.09 | 147.4 | 90.1 | **1.64x** |
| 4 | **3.47** | 5.77 | 288.1 | 173.3 | **1.66x** |
| 8 | **2.03** | 3.49 | 492.8 | 287.1 | **1.72x** |
| 12 | **1.46** | 2.53 | 686.6 | 395.5 | **1.74x** |
| 24 | **1.25** | 2.08 | 803.4 | 480.4 | **1.67x** |

#### 90% Reads

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **14.63** | 24.64 | 68.4 | 40.6 | **1.68x** |
| 2 | **8.15** | 13.62 | 122.7 | 73.4 | **1.67x** |
| 4 | **4.35** | 7.48 | 229.7 | 133.6 | **1.72x** |
| 8 | **3.58** | 5.86 | 279.2 | 170.8 | **1.63x** |
| 12 | **3.13** | 5.44 | 319.6 | 183.8 | **1.74x** |
| 24 | **2.63** | 5.17 | 380.2 | 193.6 | **1.96x** |

#### 75% Reads

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **17.02** | 29.98 | 58.8 | 33.4 | **1.76x** |
| 2 | **10.01** | 17.59 | 99.9 | 56.9 | **1.76x** |
| 4 | **5.74** | 10.43 | 174.2 | 95.9 | **1.82x** |
| 8 | **5.20** | 8.26 | 192.3 | 121.0 | **1.59x** |
| 12 | **5.51** | 9.09 | 181.5 | 110.0 | **1.65x** |
| 24 | **4.31** | 9.02 | 232.1 | 110.8 | **2.09x** |

### Allocations (`B/op`)

| Workload | `xsync.Map` (B/op) | `sync.Map` (B/op) | Notes |
| --- | ---: | ---: | --- |
| 100% / 99% Reads | 0 | 0 | Go reports integer-truncated B/op (`< 1 B/op` rounds to `0`) |
| 90% Reads (5% Store) | **0** | 3 | `xsync.Map` allocates ~0.8 B/op (5% × 16 B entry) |
| 75% Reads (12.5% Store) | **1–2** | 8 | ~4x lower allocation rate in `xsync.Map` |

### Why `xsync.Map` Remains Faster — and Benchmark Caveats

**Why `xsync.Map` leads:**
1. **Cache locality (flat buckets vs. pointer-chasing trie):** `xsync.Map` indexes directly into a contiguous slice of 64-byte cache-line buckets and checks up to 5 entries via SWAR metadata in one cache line. `HashTrieMap` traverses ~3–4 heap-allocated 16-way `indirect` nodes for 1,000 keys (and more levels for larger maps).
2. **No interface boxing or type assertions:** `xsync.Map[K, V]` stores typed keys and values in a compact 16-byte `entry[int, int]`. `sync.Map` boxes keys and values into `any` (escaping integers ≥ 256 to the heap) and allocates 48-byte `entry[any, any]` nodes plus ~152-byte `indirect` nodes when trie branches expand and collapse.
3. **Less lock contention under writes:** At 75% reads, `sync.Map` throughput plateaus around 8 CPUs (~110M ops/s) due to parent-node lock contention when pruning/expanding `indirect` nodes, whereas `xsync.Map` continues scaling up to 285M ops/s at 24 CPUs.

**Caveats to keep in mind:**
- **Integer-key fast path:** These benchmarks use `int` keys, where `xsync.Map` also benefits from its inline `hashUint64` hasher (non-integer keys like `string` use `maphash.Comparable`). That said, for string or struct keys, `sync.Map` still pays interface boxing and multi-level trie traversal overhead.
- **Working set size:** These benchmarks test a 1,000-entry map. For very small or mostly-empty maps, `sync.Map`'s incremental trie avoids `xsync.Map`'s upfront table allocation.
- **Presizing in `WarmUp`:** `BenchmarkMapInt_WarmUp` passes `WithPresize(1000)` (`sync.Map` has no presize option), though both maps are fully populated before timing begins; `NoWarmUp` starts both maps empty and still shows a 1.6x–2.1x advantage for `xsync.Map`.

---

## API & Feature Comparison

| Feature / Method | `xsync.Map[K, V]` | `sync.Map` |
| --- | --- | --- |
| **Generics / compile-time type safety** | Yes (`Map[K comparable, V any]`) | No (`any` keys and values) |
| **Zero-value usable** | No (must call `NewMap`, zero value panics) | Yes (`var m sync.Map`) |
| **Basic CRUD** (`Load`, `Store`, `Delete`, `LoadOrStore`, `LoadAndDelete`, `Clear`) | Yes | Yes |
| **Swap / replace** | `LoadAndStore` (returns given value if absent; check `loaded`) | `Swap` (returns `nil` if absent) |
| **Atomic read-modify-write** | `Compute` (update, delete, or cancel under bucket lock; works for **any** `V`) | `CompareAndSwap` / `CompareAndDelete` (requires CAS retry loop; panics if `V` is not comparable) |
| **Atomic lazy initialization** | `LoadOrCompute` (computes once under contention, supports cancel) | No (use `LoadOrStore` with speculative allocation or external `sync.Once`) |
| **Bulk conditional delete** | `DeleteMatching` (atomic per-bucket check & delete) | No (must iterate with `Range` + `Delete`, which is non-atomic) |
| **Approximate size** | `Size()` (O(stripes), no full scan) | No (must count via `Range`, O(N)) |
| **Go 1.23+ range-over-func iterators** | `All()`, `AllRelaxed()` (`iter.Seq2[K, V]`) | No (`Range` callback only) |
| **Lock-free fast iteration** | `RangeRelaxed`, `AllRelaxed` (may revisit concurrently re-inserted keys) | `Range` is already lock-free and visits each key at most once |
| **Plain map conversion** | `ToPlainMap(m)` | No |
| **Runtime stats / introspection** | `Stats()` (table size, bucket distribution, growths/shrinks) | No |
| **Capacity / resize tuning** | `WithPresize(n)`, `WithGrowOnly()` | No |
| **Dependencies** | External module (`github.com/puzpuzpuz/xsync/v4`, Go 1.24+) | Go standard library (zero dependencies) |

---

## Pros and Cons

### `xsync.Map`

**Pros:**
- **Faster & lower allocation overhead:** 1.6x–2.6x faster across read-only, read-heavy, and mixed workloads on Go 1.27.5, with better scaling on write-heavy workloads at high core counts and ~4x fewer bytes allocated per op on writes.
- **Type-safe generics:** Compile-time type checking with zero `any` boxing or runtime type assertions.
- **Much richer atomic API:** `Compute` handles arbitrary atomic read-modify-write updates (even for non-comparable values like slices or structs containing slices), `LoadOrCompute` avoids redundant expensive initializations, and `DeleteMatching` enables atomic bulk eviction (e.g., TTL caches).
- **Ergonomic helpers:** `Size()`, Go 1.23+ `All()`/`AllRelaxed()` iterators, `ToPlainMap`, `Stats()`, `WithPresize`, and `WithGrowOnly`.

**Cons:**
- **External dependency:** Adds a third-party dependency and requires Go 1.24+.
- **Not zero-value usable:** Must be constructed via `xsync.NewMap` and shared as a pointer; calling methods on a zero `xsync.Map` panics.
- **Higher baseline memory for tiny/empty maps:** Allocates ~2.7 KB upfront per map instance (32 buckets + 8 striped counters), which matters if you embed thousands of empty or tiny maps.
- **Locking callbacks can deadlock if misused:** Functions passed to `Compute`, `LoadOrCompute`, and `DeleteMatching` execute while holding a bucket lock — they must be fast and must never modify or iterate the same map.
- **Table rehashing & lazy shrinking:** Growth triggers cooperative table rehashing (writers help transfer buckets; readers remain non-blocking), and automatic shrinking only triggers when occupancy falls below 1/128 (or on `Clear`).
- **`Range` acquires per-bucket locks:** Standard `Range`/`All` locks each bucket briefly to snapshot entries (though `RangeRelaxed`/`AllRelaxed` is lock-free with relaxed uniqueness).

### `sync.Map` (Go 1.24+)

**Pros:**
- **Standard library:** Zero external dependencies, backed by Go's compatibility promise.
- **Zero-value ready:** `var m sync.Map` works out of the box with no constructor and zero heap allocations until first write.
- **Small footprint & prompt shrinking:** Minimal memory usage for empty or small maps, and empty trie nodes are reclaimed immediately on `Delete` without waiting for a low-occupancy threshold.
- **No global rehashing pauses:** Incremental 16-way trie growth/shrinking avoids full-table resize transfers.
- **Strong, simple concurrency rules:** No callback-under-lock deadlock footguns; `Range` is lock-free, visits each key at most once, and allows the callback to freely mutate the map.
- **Good modern performance:** Since Go 1.24, scales well across cores on both read-heavy and moderate write workloads with no warm-up penalty.
- **Heterogeneous types:** Supports storing mixed key/value types in the same map if needed.

**Cons:**
- **Untyped (`any`):** No compile-time type safety; requires type assertions on every read and incurs interface boxing allocations on writes.
- **Minimal API:** No `Compute`, `LoadOrCompute`, `DeleteMatching`, `Size`, `All` iterator, presizing, or stats.
- **Limited atomic updates:** `CompareAndSwap` / `CompareAndDelete` require manual CAS retry loops and panic on non-comparable value types (slices, maps, functions, or structs containing them).
- **Slower & higher allocation overhead than `xsync.Map`:** Pointer-chasing across trie levels, interface boxing, and trie node expansion/pruning churn make it 1.6x–2.6x slower in these benchmarks, with earlier throughput saturation under heavy concurrent writes.

---

## When to Choose Which

- **Choose `xsync.Map` when:**
  - Concurrent map throughput, latency, or GC pressure is on a hot path.
  - You want compile-time generic type safety without writing boilerplate wrappers.
  - You need atomic per-key read-modify-write (`Compute`), single-evaluation lazy init (`LoadOrCompute`), atomic bulk cleanup (`DeleteMatching`), `Size()`, or `iter.Seq2` iteration (`All()`).
  - You know approximate capacity ahead of time (`WithPresize`) or have a grow-only map (`WithGrowOnly`).
- **Choose `sync.Map` (Go 1.24+) when:**
  - You want zero external dependencies and standard-library simplicity.
  - You need a usable zero value (e.g., embedded in structs with no constructor) or hold many tiny/often-empty maps where ~2.7 KB per map would add up.
  - Basic `Load`/`Store`/`Delete`/`LoadOrStore`/`Swap`/`Range` is all you need and `sync.Map`'s performance is already plenty for your workload.
