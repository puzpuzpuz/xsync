# `xsync.Map` vs. `sync.Map` (Go 1.24+ `HashTrieMap`)

Starting in **Go 1.24**, Go's standard library replaced the legacy two-map (`read` + mutex-guarded `dirty`) implementation of `sync.Map` with `internal/sync.HashTrieMap[any, any]`, a concurrent 16-way hash-trie. That rewrite dramatically improved `sync.Map` — eliminating warm-up stalls, adding prompt memory shrinking on deletes, and enabling multi-core scaling on mixed read/write workloads.

This page compares `xsync.Map` (v4) against the modern `HashTrieMap`-backed `sync.Map` — plus a `sync.RWMutex`-guarded built-in `map` baseline — on **Go 1.27.5** across integer keys, string keys, map sizes from `0` to `100,000` entries, concurrent iteration (`Range`), live heap footprint, and API/design trade-offs.

---

## Executive Summary

- **Modern `sync.Map` is a huge leap over pre-1.24 Go.** Unlike the legacy implementation (see [BENCHMARKS.md](BENCHMARKS.md) on Go 1.19, where `sync.Map` degraded under concurrent writes), the `HashTrieMap`-based `sync.Map` scales well across cores on read-heavy and mixed workloads and has virtually no warm-up penalty.
- **`xsync.Map` remains substantially faster across both integer and string keys:**
  - **`[int, int]` (1,000 entries, 42 cases):** **1.6x–2.6x** faster than `sync.Map` (geomean **1.89x** throughput / **-47% ns/op**, `p = 0.002`).
  - **`[string, int]` (1,000 entries, 42 cases, using `maphash.Comparable`):** **1.3x–2.4x** faster than `sync.Map` (geomean **1.57x** throughput / **-36% ns/op**, `p = 0.002`).
  - **Size scaling (`16` to `100,000` string entries, natural growth without `WithPresize`, 36 cases):** **1.3x–3.4x** faster (geomean **1.76x** throughput / **-43% ns/op**, `p = 0.002`). On 100k-entry reads, `xsync.Map`'s lead widens to **2.0x–2.2x** as `HashTrieMap` chases deeper pointer trees across L3 cache.
  - **Write allocations:** `xsync.Map` allocates **~3x–4x fewer bytes/op** than `sync.Map` under write-heavy workloads.
- **Plain `sync.RWMutex` + built-in `map` is competitive only at 1 CPU:** At 1 CPU it beats `sync.Map` and closely trails `xsync.Map` with zero steady-state overwrite allocations, but at 2–24 CPUs it degrades sharply even on 100% reads (up to **19.4x slower** than `xsync.Map` on string reads at 24 CPUs).
- **Where `sync.Map` wins in benchmarks:**
  - **Empty and tiny maps (memory):** `sync.Map` uses **48 B** empty and **1.7–2.0 KB** at 16 entries, vs. **~3.0 KB** empty and **3.3–3.4 KB** at 16 entries for `xsync.Map`. However, at **1,000–100,000 entries**, the tables flip: `xsync.Map` uses **2.2x–3.2x less live heap memory** (3.9–4.7 MB vs. 12.6–13.4 MB at 100k entries).
  - **Strict concurrent `Range`:** `sync.Map.Range` is lock-free and scales across cores, beating `xsync.Map.Range` (which acquires per-bucket locks) by up to **5.6x** at 12 CPUs. If relaxed uniqueness during concurrent delete+reinsert is acceptable, lock-free `xsync.Map.RangeRelaxed` is **2.2x–2.6x faster** than `sync.Map.Range` at all core counts.
- **Beyond benchmarks:** `xsync.Map` provides compile-time generics and a richer atomic API (`Compute`, `ComputeRange`, `LoadOrCompute`, `DeleteMatching`, `Size`, `All`, `RangeRelaxed`), while `sync.Map` is in the standard library, has a usable zero value, and grows/shrinks incrementally without table rehashing.

---

## Architecture Comparison

| Aspect | `xsync.Map[K, V]` | `sync.Map` (Go 1.24+) |
| --- | --- | --- |
| **Data structure** | Modified Cache-Line Hash Table (CLHT) with SWAR 7-bit metadata tags; 5 entries per 64-byte bucket | 16-way concurrent hash-trie (`internal/sync.HashTrieMap[any, any]`), 4 hash bits per level |
| **Type system** | Generic (`K comparable, V any`), no interface boxing | Untyped (`any` keys and values); boxes values into interfaces |
| **Read path** | Lock-free & obstruction-free; 1 flat table lookup + cache-line metadata scan | Lock-free atomic pointer traversal down trie levels (~3–4 hops for 1,000 keys, ~5 for 100,000 keys) |
| **Write path** | Per-bucket `sync.Mutex`; allocates immutable `entry[K, V]` | Per-`indirect`-node `sync.Mutex`; allocates `entry[any, any]` and expands/prunes `indirect` nodes |
| **Resizing & shrinking** | Power-of-2 table growth/shrinking via cooperative parallel rehashing; shrinks when occupancy drops below 1/128 | Incremental node-by-node expansion; prunes empty `indirect` nodes immediately on delete |
| **Hashing** | Fast inline integer hash (`hashUint64`) for integer keys; `maphash.Comparable` for all other types (per-map random seed) | Runtime type hasher via function pointer (per-map random seed) |
| **Empty map footprint** | ~3.0 KB upfront (32 buckets × 64 B + 8 counter stripes × 64 B + struct/table metadata) | 48 bytes (0 heap allocations until first write) |
| **Large map footprint (100k entries)** | 3.9–4.7 MB (~39–47 B/entry) | 12.6–13.4 MB (~126–134 B/entry) |

---

## Benchmark Setup

- **Go version:** `go1.27.5 linux/amd64`
- **CPU:** AMD Ryzen 9 7900 (12 physical cores / 24 hardware threads; 384 KiB L1d, 12 MiB L2, 64 MiB L3)
- **Workloads (in [map_test.go](map_test.go)):** Uniform random keys across the configured key space:
  - `reads=100%`: 100% `Load`
  - `reads=99%`: 99% `Load`, 0.5% `Store`, 0.5% `Delete`
  - `reads=90%`: 90% `Load`, 5% `Store`, 5% `Delete`
  - `reads=75%`: 75% `Load`, 12.5% `Store`, 12.5% `Delete`
  - **String keys:** 46–49 byte strings (`"what_a_looooooooooooooooooooooong_key_prefix_" + strconv.Itoa(i)`), stored with distinct backing arrays from lookup keys so equality checks cannot short-circuit on pointer identity. Uses `maphash.Comparable` in `xsync.Map` (no integer-hasher fast path).
  - **WarmUp:** Map is pre-populated before timing (`BenchmarkMap_WarmUp` and `BenchmarkMapInt_WarmUp` pass `WithPresize(1000)`; `BenchmarkMapSizing` does **not** pass `WithPresize`, so both maps grow naturally).
  - **NoWarmUp:** Map starts empty; neither map is presized.
- **Methodology:** `-benchmem -benchtime=500ms -count=6 -timeout=0` (and `-benchtime=1x -count=6` for memory footprint). Values below are **medians of 6 runs** analyzed with `benchstat`. Lower `ns/op` (higher `ops/s`) is better.

<details>
<summary>Exact benchmark commands</summary>

```bash
# 1. Integer keys (1,000 entries): xsync.Map vs. sync.Map vs. RWMutex+map
go test -run='^$' -bench='^Benchmark(MapInt|IntMapStandard|IntMapRWMutex)_' \
  -benchmem -cpu=1,2,4,8,12,24 -benchtime=500ms -count=6 -timeout=0 .

# 2. String keys (1,000 entries): xsync.Map vs. sync.Map vs. RWMutex+map
go test -run='^$' -bench='^Benchmark(Map|MapStandard|MapRWMutex)_(NoWarmUp|WarmUp)$' \
  -benchmem -cpu=1,2,4,8,12,24 -benchtime=500ms -count=6 -timeout=0 .

# 3. Working-set size scaling (16 / 1,000 / 100,000 string entries, no WithPresize)
go test -run='^$' -bench='^Benchmark(MapSizing|MapStandardSizing)$' \
  -benchmem -cpu=1,4,12,24 -benchtime=500ms -count=6 -timeout=0 .

# 4. Concurrent Range iteration (1,000 string entries)
go test -run='^$' -bench='^Benchmark(MapRange|MapRangeRelaxed|MapStandardRange)$' \
  -benchmem -cpu=1,2,4,8,12,24 -benchtime=500ms -count=6 -timeout=0 .

# 5. Live heap memory footprint (0 / 16 / 1,000 / 100,000 entries)
go test -run='^$' -bench='^BenchmarkMapMemoryFootprint$' \
  -benchtime=1x -count=6 -timeout=0 .
```

</details>

---

## 1. String Keys (1,000 Entries): `xsync.Map` vs. `sync.Map` vs. `RWMutex+map`

This suite isolates the data-structure and generics differences without `xsync.Map`'s integer-key `hashUint64` fast path: `xsync.Map[string, int]` hashes every key through `maphash.Comparable`. Every `xsync.Map` vs. `sync.Map` comparison across all 42 cases is statistically significant (`p = 0.002`).

### Geomean Summary (All 42 `xsync.Map` vs. `sync.Map` Cases)

| Metric | `sync.Map` | `xsync.Map` | Delta |
| --- | ---: | ---: | ---: |
| **ns/op (geomean)** | 8.95 ns/op | **5.72 ns/op** | **-36.16%** |
| **ops/s (geomean)** | 111.7M ops/s | **175.0M ops/s** | **+56.66% (1.57x)** |

Across the 24 `WarmUp` cases that also include `sync.RWMutex + map`: geomean is **25.96 ns/op** (38.5M ops/s) for `RWMutex+map`, **8.31 ns/op** (120.3M ops/s, **3.1x** faster) for `sync.Map`, and **5.20 ns/op** (192.2M ops/s, **5.0x** faster) for `xsync.Map`.

### With Warm-Up (1,000 `[string, int]` Entries)

#### 100% Reads (100% Load)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **16.19** | 26.43 | 17.16 | 61.8 | 37.8 | 58.3 | **1.63x** | **1.06x** |
| 2 | **8.31** | 13.07 | 18.14 | 120.3 | 76.5 | 55.1 | **1.57x** | **2.18x** |
| 4 | **4.12** | 6.59 | 19.27 | 243.0 | 151.8 | 51.9 | **1.60x** | **4.68x** |
| 8 | **2.15** | 3.41 | 27.13 | 465.8 | 293.0 | 36.9 | **1.59x** | **12.64x** |
| 12 | **1.52** | 2.41 | 29.29 | 657.3 | 415.3 | 34.1 | **1.58x** | **19.26x** |
| 24 | **1.53** | 2.08 | 29.62 | 655.2 | 481.4 | 33.8 | **1.36x** | **19.41x** |

#### 99% Reads (99% Load, 0.5% Store, 0.5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **17.64** | 24.48 | 19.71 | 56.7 | 40.8 | 50.7 | **1.39x** | **1.12x** |
| 2 | **8.82** | 12.43 | 23.84 | 113.4 | 80.5 | 41.9 | **1.41x** | **2.70x** |
| 4 | **4.46** | 6.37 | 26.00 | 224.2 | 157.0 | 38.5 | **1.43x** | **5.83x** |
| 8 | **2.56** | 3.73 | 30.19 | 389.9 | 268.1 | 33.1 | **1.45x** | **11.77x** |
| 12 | **1.84** | 2.72 | 31.42 | 542.6 | 367.9 | 31.8 | **1.48x** | **17.05x** |
| 24 | **1.46** | 2.37 | 32.84 | 683.9 | 421.3 | 30.5 | **1.62x** | **22.45x** |

#### 90% Reads (90% Load, 5% Store, 5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **18.98** | 28.88 | 20.80 | 52.7 | 34.6 | 48.1 | **1.52x** | **1.10x** |
| 2 | **10.52** | 15.72 | 25.18 | 95.0 | 63.6 | 39.7 | **1.49x** | **2.39x** |
| 4 | **5.66** | 8.46 | 26.79 | 176.6 | 118.2 | 37.3 | **1.49x** | **4.73x** |
| 8 | **4.18** | 6.15 | 28.46 | 239.1 | 162.5 | 35.1 | **1.47x** | **6.81x** |
| 12 | **3.35** | 5.67 | 28.19 | 298.4 | 176.5 | 35.5 | **1.69x** | **8.41x** |
| 24 | **2.78** | 5.65 | 29.19 | 359.7 | 176.9 | 34.3 | **2.03x** | **10.50x** |

#### 75% Reads (75% Load, 12.5% Store, 12.5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **22.39** | 34.38 | 23.04 | 44.7 | 29.1 | 43.4 | **1.54x** | **1.03x** |
| 2 | **12.75** | 20.42 | 27.88 | 78.4 | 49.0 | 35.9 | **1.60x** | **2.19x** |
| 4 | **7.02** | 11.59 | 28.79 | 142.4 | 86.3 | 34.7 | **1.65x** | **4.10x** |
| 8 | **5.45** | 9.68 | 29.61 | 183.5 | 103.3 | 33.8 | **1.78x** | **5.43x** |
| 12 | **5.34** | 10.18 | 29.73 | 187.2 | 98.2 | 33.6 | **1.91x** | **5.56x** |
| 24 | **4.58** | 10.79 | 30.61 | 218.5 | 92.6 | 32.7 | **2.36x** | **6.69x** |

### Without Warm-Up (Empty Map Start, 1,000 `[string, int]` Key Space)

| Workload | CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 99% Reads | 1 | **18.96** | 24.73 | 52.8 | 40.4 | **1.30x** |
| 99% Reads | 2 | **9.64** | 12.54 | 103.7 | 79.8 | **1.30x** |
| 99% Reads | 4 | **4.79** | 6.43 | 208.9 | 155.6 | **1.34x** |
| 99% Reads | 8 | **2.71** | 4.02 | 368.7 | 248.7 | **1.48x** |
| 99% Reads | 12 | **1.98** | 3.10 | 505.7 | 322.4 | **1.57x** |
| 99% Reads | 24 | **1.89** | 2.68 | 530.1 | 373.3 | **1.42x** |
| 90% Reads | 1 | **21.02** | 29.02 | 47.6 | 34.5 | **1.38x** |
| 90% Reads | 2 | **11.10** | 16.12 | 90.1 | 62.0 | **1.45x** |
| 90% Reads | 4 | **5.95** | 8.69 | 168.0 | 115.0 | **1.46x** |
| 90% Reads | 8 | **4.41** | 6.87 | 226.8 | 145.7 | **1.56x** |
| 90% Reads | 12 | **3.95** | 6.19 | 253.0 | 161.5 | **1.57x** |
| 90% Reads | 24 | **3.50** | 6.10 | 285.7 | 164.0 | **1.74x** |
| 75% Reads | 1 | **23.61** | 34.47 | 42.4 | 29.0 | **1.46x** |
| 75% Reads | 2 | **13.46** | 20.65 | 74.3 | 48.4 | **1.53x** |
| 75% Reads | 4 | **7.45** | 12.17 | 134.3 | 82.2 | **1.63x** |
| 75% Reads | 8 | **6.41** | 10.52 | 156.1 | 95.1 | **1.64x** |
| 75% Reads | 12 | **6.49** | 11.27 | 154.2 | 88.7 | **1.74x** |
| 75% Reads | 24 | **5.42** | 11.20 | 184.5 | 89.3 | **2.07x** |

---

## 2. Working-Set Size Scaling (`16`, `1,000`, `100,000` String Entries, No `WithPresize`)

Both maps start empty and grow naturally during warm-up (no `WithPresize` on `xsync.Map`). Across all 36 cases, geomean is **12.42 ns/op** (80.5M ops/s) for `sync.Map` vs. **7.05 ns/op** (141.8M ops/s) for `xsync.Map` (**-43.23% ns/op / 1.76x faster**, `p = 0.002` on every case).

### Small Map (`16` Entries — L1 Resident, Shallow Trie)

| Workload | CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100% Reads | 1 | **13.86** | 22.38 | 72.1 | 44.7 | **1.61x** |
| 100% Reads | 4 | **3.48** | 5.49 | 287.4 | 182.2 | **1.58x** |
| 100% Reads | 12 | **1.28** | 1.99 | 778.3 | 501.9 | **1.55x** |
| 100% Reads | 24 | **1.19** | 1.56 | 842.2 | 643.2 | **1.31x** |
| 90% Reads | 1 | **17.17** | 22.94 | 58.2 | 43.6 | **1.34x** |
| 90% Reads | 4 | **6.04** | 12.16 | 165.4 | 82.3 | **2.01x** |
| 90% Reads | 12 | **8.44** | 15.30 | 118.5 | 65.4 | **1.81x** |
| 90% Reads | 24 | **6.72** | 22.52 | 148.9 | 44.5 | **3.35x** |
| 75% Reads | 1 | **19.90** | 27.96 | 50.2 | 35.8 | **1.41x** |
| 75% Reads | 4 | **8.79** | 22.05 | 113.8 | 45.4 | **2.51x** |
| 75% Reads | 12 | **11.93** | 30.14 | 83.9 | 33.2 | **2.53x** |
| 75% Reads | 24 | **15.46** | 41.73 | 64.7 | 24.0 | **2.70x** |

*Why the gap spikes on 16-entry writes:* With only 16 keys, most concurrent writes in `HashTrieMap` collide on the root `indirect` node's single mutex, whereas `xsync.Map` distributes those keys across 32 independent bucket mutexes.

### Medium Map (`1,000` Entries — L2 Resident, Natural Growth)

| Workload | CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100% Reads | 1 | **16.25** | 26.09 | 61.5 | 38.3 | **1.61x** |
| 100% Reads | 4 | **4.07** | 6.52 | 245.9 | 153.4 | **1.60x** |
| 100% Reads | 12 | **1.51** | 2.39 | 663.0 | 418.1 | **1.59x** |
| 100% Reads | 24 | **1.52** | 2.06 | 656.7 | 484.7 | **1.36x** |
| 90% Reads | 1 | **19.05** | 27.96 | 52.5 | 35.8 | **1.47x** |
| 90% Reads | 4 | **5.57** | 8.41 | 179.4 | 118.9 | **1.51x** |
| 90% Reads | 12 | **3.49** | 5.36 | 286.5 | 186.4 | **1.54x** |
| 90% Reads | 24 | **2.87** | 4.48 | 349.0 | 223.1 | **1.56x** |
| 75% Reads | 1 | **22.15** | 34.41 | 45.1 | 29.1 | **1.55x** |
| 75% Reads | 4 | **7.14** | 11.33 | 140.0 | 88.2 | **1.59x** |
| 75% Reads | 12 | **6.01** | 8.36 | 166.5 | 119.5 | **1.39x** |
| 75% Reads | 24 | **4.93** | 7.34 | 202.8 | 136.2 | **1.49x** |

### Large Map (`100,000` Entries — L3 Cache Pressure, Deep Trie)

| Workload | CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100% Reads | 1 | **42.56** | 94.78 | 23.5 | 10.6 | **2.23x** |
| 100% Reads | 4 | **10.54** | 22.79 | 94.9 | 43.9 | **2.16x** |
| 100% Reads | 12 | **3.66** | 7.43 | 272.9 | 134.5 | **2.03x** |
| 100% Reads | 24 | **3.38** | 5.70 | 295.5 | 175.4 | **1.69x** |
| 90% Reads | 1 | **34.37** | 75.62 | 29.1 | 13.2 | **2.20x** |
| 90% Reads | 4 | **8.58** | 17.52 | 116.5 | 57.1 | **2.04x** |
| 90% Reads | 12 | **3.97** | 7.36 | 252.2 | 135.9 | **1.86x** |
| 90% Reads | 24 | **3.40** | 5.57 | 294.0 | 179.7 | **1.64x** |
| 75% Reads | 1 | **52.65** | 88.48 | 19.0 | 11.3 | **1.68x** |
| 75% Reads | 4 | **10.99** | 21.54 | 91.1 | 46.4 | **1.96x** |
| 75% Reads | 12 | **5.81** | 10.43 | 172.0 | 95.9 | **1.79x** |
| 75% Reads | 24 | **4.45** | 7.79 | 224.9 | 128.3 | **1.75x** |

*Why the read lead widens at 100k entries:* `xsync.Map` still performs a single indexed lookup into a contiguous bucket array (4.7 MB fits comfortably in L3), while `HashTrieMap` traverses ~5 pointer-linked `indirect` nodes across a 13.4 MB working set.

---

## 3. Integer Keys (1,000 Entries): `xsync.Map` vs. `sync.Map` vs. `RWMutex+map`

With `[int, int]` keys, `xsync.Map` also benefits from its inline `hashUint64` hasher and avoids boxing integer keys/values ≥ 256 onto the heap. Every `xsync.Map` vs. `sync.Map` comparison across all 42 cases is statistically significant (`p = 0.002`).

### Geomean Summary (All 42 `xsync.Map` vs. `sync.Map` Cases)

| Metric | `sync.Map` | `xsync.Map` | Delta |
| --- | ---: | ---: | ---: |
| **ns/op (geomean)** | 7.45 ns/op | **3.95 ns/op** | **-46.97%** |
| **ops/s (geomean)** | 134.3M ops/s | **253.3M ops/s** | **+88.58% (1.89x)** |

### With Warm-Up (1,000 `[int, int]` Entries)

#### 100% Reads (100% Load)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **7.38** | 17.53 | 9.17 | 135.5 | 57.0 | 109.1 | **2.38x** | **1.24x** |
| 2 | **3.69** | 8.78 | 18.34 | 270.8 | 113.8 | 54.9 | **2.38x** | **4.97x** |
| 4 | **1.87** | 4.44 | 16.52 | 534.6 | 225.2 | 60.5 | **2.37x** | **8.83x** |
| 8 | **0.98** | 2.32 | 26.15 | 1,024.7 | 430.4 | 38.2 | **2.38x** | **26.68x** |
| 12 | **0.69** | 1.64 | 26.00 | 1,459.8 | 611.6 | 38.5 | **2.39x** | **37.68x** |
| 24 | **0.59** | 1.33 | 30.89 | 1,700.4 | 749.9 | 32.4 | **2.27x** | **52.36x** |

#### 99% Reads (99% Load, 0.5% Store, 0.5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **12.37** | 21.42 | 17.46 | 80.9 | 46.7 | 57.3 | **1.73x** | **1.41x** |
| 2 | **6.27** | 10.97 | 19.99 | 159.4 | 91.2 | 50.0 | **1.75x** | **3.19x** |
| 4 | **3.19** | 5.63 | 22.12 | 313.9 | 177.6 | 45.2 | **1.77x** | **6.93x** |
| 8 | **1.83** | 3.28 | 25.94 | 545.4 | 304.6 | 38.6 | **1.79x** | **14.17x** |
| 12 | **1.32** | 2.42 | 26.95 | 755.1 | 412.9 | 37.1 | **1.83x** | **20.42x** |
| 24 | **0.96** | 1.97 | 29.91 | 1,039.2 | 506.7 | 33.4 | **2.05x** | **31.16x** |

#### 90% Reads (90% Load, 5% Store, 5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **13.72** | 24.48 | 17.64 | 72.9 | 40.9 | 56.7 | **1.78x** | **1.29x** |
| 2 | **7.67** | 13.67 | 20.87 | 130.4 | 73.2 | 47.9 | **1.78x** | **2.72x** |
| 4 | **4.09** | 7.55 | 22.41 | 244.3 | 132.4 | 44.6 | **1.85x** | **5.48x** |
| 8 | **3.18** | 5.41 | 23.04 | 314.1 | 184.7 | 43.4 | **1.70x** | **7.25x** |
| 12 | **2.65** | 5.12 | 23.27 | 377.1 | 195.4 | 43.0 | **1.93x** | **8.78x** |
| 24 | **2.13** | 4.89 | 24.14 | 469.6 | 204.6 | 41.4 | **2.30x** | **11.33x** |

#### 75% Reads (75% Load, 12.5% Store, 12.5% Delete)

| CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `RWMutex+map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | `RWMutex+map` (M ops/s) | `xsync` vs. `sync.Map` | `xsync` vs. `RWMutex` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **16.06** | 30.80 | 19.38 | 62.3 | 32.5 | 51.6 | **1.92x** | **1.21x** |
| 2 | **9.45** | 17.67 | 23.13 | 105.8 | 56.6 | 43.2 | **1.87x** | **2.45x** |
| 4 | **5.28** | 10.25 | 24.66 | 189.5 | 97.7 | 40.5 | **1.94x** | **4.67x** |
| 8 | **4.68** | 8.87 | 25.16 | 213.6 | 112.8 | 39.7 | **1.89x** | **5.38x** |
| 12 | **4.42** | 9.49 | 25.09 | 226.0 | 105.4 | 39.9 | **2.15x** | **5.68x** |
| 24 | **3.51** | 9.21 | 25.04 | 285.3 | 108.6 | 39.9 | **2.63x** | **7.13x** |

### Without Warm-Up (Empty Map Start, 1,000 `[int, int]` Key Space)

| Workload | CPUs | `xsync.Map` (ns/op) | `sync.Map` (ns/op) | `xsync.Map` (M ops/s) | `sync.Map` (M ops/s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 99% Reads | 1 | **13.47** | 21.75 | 74.3 | 46.0 | **1.61x** |
| 99% Reads | 2 | **6.79** | 11.09 | 147.4 | 90.1 | **1.64x** |
| 99% Reads | 4 | **3.47** | 5.77 | 288.1 | 173.3 | **1.66x** |
| 99% Reads | 8 | **2.03** | 3.49 | 492.8 | 287.1 | **1.72x** |
| 99% Reads | 12 | **1.46** | 2.53 | 686.6 | 395.5 | **1.74x** |
| 99% Reads | 24 | **1.25** | 2.08 | 803.4 | 480.4 | **1.67x** |
| 90% Reads | 1 | **14.63** | 24.64 | 68.4 | 40.6 | **1.68x** |
| 90% Reads | 2 | **8.15** | 13.62 | 122.7 | 73.4 | **1.67x** |
| 90% Reads | 4 | **4.35** | 7.48 | 229.7 | 133.6 | **1.72x** |
| 90% Reads | 8 | **3.58** | 5.86 | 279.2 | 170.8 | **1.63x** |
| 90% Reads | 12 | **3.13** | 5.44 | 319.6 | 183.8 | **1.74x** |
| 90% Reads | 24 | **2.63** | 5.17 | 380.2 | 193.6 | **1.96x** |
| 75% Reads | 1 | **17.02** | 29.98 | 58.8 | 33.4 | **1.76x** |
| 75% Reads | 2 | **10.01** | 17.59 | 99.9 | 56.9 | **1.76x** |
| 75% Reads | 4 | **5.74** | 10.43 | 174.2 | 95.9 | **1.82x** |
| 75% Reads | 8 | **5.20** | 8.26 | 192.3 | 121.0 | **1.59x** |
| 75% Reads | 12 | **5.51** | 9.09 | 181.5 | 110.0 | **1.65x** |
| 75% Reads | 24 | **4.31** | 9.02 | 232.1 | 110.8 | **2.09x** |

---

## 4. Concurrent `Range` Iteration (1,000 `[string, int]` Entries)

This benchmark runs full 1,000-entry `Range` scans in parallel across goroutines (0 `B/op` for all three):

| CPUs | `xsync.Map.RangeRelaxed` (µs/op) | `sync.Map.Range` (µs/op) | `xsync.Map.Range` (µs/op) | `RangeRelaxed` vs. `sync.Map` | `Range` vs. `sync.Map` |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | **1.63** | 4.16 | 3.78 | **2.55x faster** (`p=0.002`) | **1.10x faster** (`p=0.002`) |
| 2 | **0.82** | 2.11 | 2.15 | **2.58x faster** (`p=0.002`) | ~tied (`p=0.084`) |
| 4 | **0.42** | 1.04 | 1.38 | **2.48x faster** (`p=0.002`) | 1.33x slower (`p=0.002`) |
| 8 | **0.22** | 0.56 | 1.56 | **2.54x faster** (`p=0.002`) | 2.81x slower (`p=0.002`) |
| 12 | **0.16** | 0.39 | 2.18 | **2.47x faster** (`p=0.002`) | 5.63x slower (`p=0.002`) |
| 24 | **0.15** | 0.33 | 1.75 | **2.23x faster** (`p=0.002`) | 5.23x slower (`p=0.002`) |
| **Geomean** | **0.38** | 0.93 | 2.01 | **2.47x faster** | 2.16x slower |

**Takeaway:**
- **`sync.Map.Range` clearly beats `xsync.Map.Range` under concurrent iteration** (4–24 CPUs), because `sync.Map.Range` is lock-free while `xsync.Map.Range` locks each bucket briefly to guarantee at-most-once snapshots across concurrent mutations.
- **`xsync.Map.RangeRelaxed` (and `AllRelaxed`) is lock-free and 2.2x–2.6x faster than `sync.Map.Range`** at every core count — use it whenever concurrent scans are hot and revisiting a concurrently deleted-and-reinserted key is acceptable.

---

## 5. Allocations & Live Heap Memory Footprint

### Steady-State Allocations (`B/op` on 1,000-Entry Workloads)

| Workload | `xsync.Map` (int / string) | `sync.Map` (int / string) | `RWMutex+map` | Notes |
| --- | ---: | ---: | ---: | --- |
| 100% / 99% Reads | 0 / 0 | 0 / 0 | 0 | Go integer-truncates `< 1 B/op` to `0` |
| 90% Reads (5% Store) | **0 / 1** | 3 / 4 | **0** | `RWMutex+map` updates pre-sized slots in place; `xsync.Map` allocates ~3–4x less than `sync.Map` |
| 75% Reads (12.5% Store) | **1–2 / 2–3** | 8 / 10 | **0** | `sync.Map` allocates larger `entry[any, any]` + boxed values + `indirect` trie nodes |

### Live Retained Heap Memory (`heap-B/map` after GC, Natural Growth)

Measured via `BenchmarkMapMemoryFootprint` (caller-owned key slice excluded so only map-internal overhead + interface boxing are counted; medians of 6 runs, `± 0–1%` variance):

| Key Type | Entries | `xsync.Map` | `sync.Map` | Winner & Ratio |
| --- | ---: | ---: | ---: | --- |
| `string` | 0 (empty) | 3,011 B (~3.0 KB) | **48 B** | **`sync.Map` (~62x smaller)** |
| `string` | 16 | 3,395 B (~3.3 KB) | **1,984 B (~1.9 KB)** | **`sync.Map` (1.71x smaller)** |
| `string` | 1,000 | **57,960 B (~56.6 KB)** | 127,596 B (~124.6 KB) | **`xsync.Map` (2.20x smaller)** |
| `string` | 100,000 | **4.47 MiB (~46.9 B/entry)** | 12.78 MiB (~134.0 B/entry) | **`xsync.Map` (2.86x smaller)** |
| `int` | 0 (empty) | 3,008 B (~3.0 KB) | **48 B** | **`sync.Map` (~62x smaller)** |
| `int` | 16 | 3,264 B (~3.2 KB) | **1,729 B (~1.7 KB)** | **`sync.Map` (1.89x smaller)** |
| `int` | 1,000 | **49,959 B (~48.8 KB)** | 117,565 B (~114.8 KB) | **`xsync.Map` (2.35x smaller)** |
| `int` | 100,000 | **3.71 MiB (~38.9 B/entry)** | 12.01 MiB (~125.9 B/entry) | **`xsync.Map` (3.24x smaller)** |

**Why the crossover happens:**
- For **0–16 entries**, `xsync.Map`'s minimum table allocation (32 buckets + 8 striped size counters = ~3.0 KB) dominates, while `sync.Map` allocates nothing until the first write.
- For **1,000+ entries**, `xsync.Map` packs 5 typed entries per 64-byte bucket (~39–47 B/entry total), whereas `sync.Map` allocates 152-byte `indirect` trie nodes, 48-byte `entry[any, any]` structs, and heap-boxed keys/values (~126–134 B/entry total — **2.2x–3.2x more live heap** and correspondingly more GC pointer scanning).

---

## Why `xsync.Map` Leads on Point Operations

1. **Cache locality (flat buckets vs. pointer-chasing trie):** `xsync.Map` indexes directly into a contiguous slice of 64-byte cache-line buckets and checks up to 5 entries via SWAR metadata in a single cache line. `HashTrieMap` traverses ~3–4 heap-allocated 16-way `indirect` nodes for 1,000 keys and ~5 levels for 100,000 keys — which is why `xsync.Map`'s read speedup grows to **2.0x–2.2x** at 100k entries even on string keys.
2. **No interface boxing or type assertions:** `xsync.Map[K, V]` stores typed keys and values in compact `entry[K, V]` structs (16 bytes for `[int, int]`, 24 bytes for `[string, int]`). `sync.Map` boxes keys and values into `any`, allocates 48-byte `entry[any, any]` nodes, and expands/prunes ~152-byte `indirect` nodes on writes.
3. **Less lock contention under writes:** On write-heavy workloads (`75%` reads), `sync.Map` plateaus around 8 CPUs on 1,000-entry maps (and degrades sharply on 16 hot keys) due to parent-node mutex contention when expanding/pruning `indirect` nodes, whereas `xsync.Map` continues scaling up to 24 CPUs.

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
| **Atomic bulk update/delete** | `ComputeRange` (update, delete, or cancel every entry; atomic per key) | No (must iterate with `Range` + `Store`/`Delete`, which is non-atomic) |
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
- **Faster & lower allocation overhead:** 1.3x–2.4x faster on string keys and 1.6x–2.6x faster on int keys across 1–24 CPUs, widening to 2.0x–2.2x on 100k-entry reads, with ~3x–4x fewer bytes allocated per op on writes.
- **2.2x–3.2x lower live heap memory for populated maps (1,000+ entries):** Compact flat buckets + typed entries avoid `HashTrieMap`'s `indirect`-node and interface-boxing overhead.
- **Type-safe generics:** Compile-time type checking with zero `any` boxing or runtime type assertions.
- **Much richer atomic API:** `Compute` handles arbitrary atomic read-modify-write updates (even for non-comparable values like slices or structs containing slices), `ComputeRange` applies such updates or deletions to all entries atomically per key, `LoadOrCompute` avoids redundant expensive initializations, and `DeleteMatching` enables atomic bulk eviction (e.g., TTL caches).
- **Ergonomic helpers:** `Size()`, Go 1.23+ `All()`/`AllRelaxed()` iterators, `ToPlainMap`, `Stats()`, `WithPresize`, and `WithGrowOnly`.

**Cons:**
- **External dependency:** Adds a third-party dependency and requires Go 1.24+.
- **Not zero-value usable:** Must be constructed via `xsync.NewMap` and shared as a pointer; calling methods on a zero `xsync.Map` panics.
- **Higher baseline memory for empty/tiny maps:** Allocates ~3.0 KB upfront per map instance (vs. 48 B for an empty `sync.Map`), which matters if you embed thousands of empty or tiny maps.
- **Locking callbacks can deadlock if misused:** Functions passed to `Compute`, `ComputeRange`, `LoadOrCompute`, and `DeleteMatching` execute while holding a bucket lock — they must be fast and must never modify or iterate the same map.
- **Table rehashing & lazy shrinking:** Growth triggers cooperative table rehashing (writers help transfer buckets; readers remain non-blocking), and automatic shrinking only triggers when occupancy falls below 1/128 (or on `Clear`).
- **Strict `Range` acquires per-bucket locks:** Under concurrent scans (4–24 CPUs), `Range`/`All` is slower than `sync.Map.Range` (use lock-free `RangeRelaxed`/`AllRelaxed` when relaxed uniqueness is acceptable).

### `sync.Map` (Go 1.24+)

**Pros:**
- **Standard library:** Zero external dependencies, backed by Go's compatibility promise.
- **Zero-value ready:** `var m sync.Map` works out of the box with no constructor and zero heap allocations until first write.
- **Tiny footprint for empty/small maps & prompt shrinking:** 48 B empty / ~1.7–2.0 KB at 16 entries, and empty trie nodes are reclaimed immediately on `Delete` without waiting for a low-occupancy threshold.
- **No global rehashing:** Incremental 16-way trie growth/shrinking avoids full-table resize transfers.
- **Simple concurrency rules & fast strict `Range`:** No callback-under-lock deadlock footguns; `Range` is lock-free, visits each key at most once, scales across cores, and allows the callback to freely mutate the map.
- **Good modern performance:** Since Go 1.24, scales well across cores on read-heavy and moderate write workloads with no warm-up penalty.
- **Heterogeneous types:** Supports storing mixed key/value types in the same map if needed.

**Cons:**
- **Untyped (`any`):** No compile-time type safety; requires type assertions on every read and incurs interface boxing allocations on writes.
- **Minimal API:** No `Compute`, `ComputeRange`, `LoadOrCompute`, `DeleteMatching`, `Size`, `All` iterator, presizing, or stats.
- **Limited atomic updates:** `CompareAndSwap` / `CompareAndDelete` require manual CAS retry loops and panic on non-comparable value types (slices, maps, functions, or structs containing them).
- **Higher latency, allocation rate, and large-map heap usage than `xsync.Map`:** Pointer-chasing across trie levels, interface boxing, and `indirect`-node overhead make it 1.3x–2.6x slower on point operations and 2.2x–3.2x larger in live heap at 1,000–100,000 entries.

---

## When to Choose Which

- **Choose `xsync.Map` when:**
  - Concurrent map throughput, latency, GC pressure, or memory usage on populated maps (1,000+ entries) is on a hot path.
  - You want compile-time generic type safety without writing boilerplate wrappers.
  - You need atomic per-key read-modify-write (`Compute`/`ComputeRange`), single-evaluation lazy init (`LoadOrCompute`), atomic bulk cleanup (`DeleteMatching`), `Size()`, or `iter.Seq2` iteration (`All()`/`AllRelaxed()`).
  - You know approximate capacity ahead of time (`WithPresize`) or have a grow-only map (`WithGrowOnly`).
- **Choose `sync.Map` (Go 1.24+) when:**
  - You want zero external dependencies and standard-library simplicity.
  - You need a usable zero value (e.g., embedded in structs with no constructor) or hold thousands of tiny/often-empty maps where ~3.0 KB per map would add up.
  - Concurrent strict `Range` scans dominate and relaxed uniqueness (`RangeRelaxed`) isn't acceptable.
  - Basic `Load`/`Store`/`Delete`/`LoadOrStore`/`Swap`/`Range` is all you need and `sync.Map`'s performance is already plenty for your workload.
- **Choose `sync.RWMutex` + built-in `map` when:**
  - Access is mostly single-goroutine / low-concurrency, or you need multi-key transactions, zero steady-state overwrite allocations, and full built-in `map` semantics.
