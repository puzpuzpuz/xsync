# xsync PR Review Checklist & Invariants

Distilled from `xsync/v4` internals and historical pull request reviews. Check every section that applies to the files touched by the PR.

## 1. Concurrency, Lock-Free Safety, and Data Races

### Map (`map.go`)
- **Audit every reader when changing bucket/pointer/meta lifecycles**: `Map` has multiple concurrent readers: `Load`, `Range`, `RangeRelaxed`, `Stats`, plus the optimistic lock-free fast paths in `LoadOrCompute` and `doComputeUnsafe`.
  - *Example (found in review of PR #214)*: `Stats()` read `b.next` twice, a plain `if b.next == nil` followed by `atomic.LoadPointer(&b.next)`. The plain read races with writers that append a bucket, and once overflow buckets can be unlinked, it also leads to a nil pointer dereference. The fix is in PR #237, so check the current code instead of assuming it's there. Any field mutated concurrently must be loaded atomically *once* into a local variable before nil-checking and dereferencing.
- **Reverse-order resize checks**: After acquiring `rootb.mu.Lock()`, checks for in-progress resize (`resizeSeq(m.resizeCtl.Load())&1 == 1`) and `m.newerTableExists(table)` must stay in reverse order of `resize`.
- **Stale table grows & resize spinning**:
  - `Store`, `doCompute`, and `doComputeUnsafe` must pass the `table` they observed full to `m.resize(table, mapGrowHint)`, not a fresh `m.table.Load()`. Keep comments documenting this caller invariant.
  - Check `m.table.Load() != knownTable` *before* the `resizeCtl` CAS (as well as after) so late writers do not briefly flip the sequence odd and stall other writers in `helpResize`.
  - Any state transition that can wake `waitForNextTable` or `waitForResize` must broadcast `resizeCond` while holding `resizeMu`.
- **Read-only fast paths before locking**: Any lock-free pre-check before `rootb.mu.Lock()` must re-validate state after acquiring the lock (the key may have been inserted/deleted/updated in the meantime). Explicitly evaluate linearizability implications when making mutating operations (like `Delete`/`LoadAndDelete`) optimistic.
- **User callback safety under bucket locks (`Compute`, `LoadOrCompute`, `DeleteMatching`)**:
  - Callbacks execute while `rootb.mu` is held. Unlocking via `recover()` is **broken** because `recover()` returns `nil` on `runtime.Goexit` (e.g., `t.Fatal` in a test), permanently deadlocking the bucket. Use a deferred unlock guarded by a flag or locked-mutex pointer (`if lockedMu != nil { lockedMu.Unlock() }`) so both panics and `runtime.Goexit` release the lock without swallowing panics.
  - Keep callback `defer` overhead **off** internal non-panicking paths (`LoadOrStore`, `LoadAndStore`, `LoadAndDelete`, `Delete`).
  - In `DeleteMatching`, a panic or `runtime.Goexit` must also subtract `bucketDeleted` via `table.addSize` so the striped size counter stays accurate.
  - In `Compute` and `LoadOrCompute`, verify `valueFn` cannot be invoked more than once across resize-retry loops (`goto compute_attempt`).
- **Document cross-path invariants**: If one path assumes a structural invariant (for example, "no empty overflow bucket exists outside a lock"), verify *every* mutation path (`doCompute`, `doComputeUnsafe`, `DeleteMatching`, `resize`) upholds it and state the invariant in a comment on the shared helper.
- **Plain vs atomic stores**: Plain stores to bucket fields are only valid on newly allocated unpublished buckets or destination buckets exclusively owned by a single resize helper. Published buckets must write `meta` and `entries` atomically, with `meta` before the entry on both insert and delete. Lock-free readers can therefore see an occupied `meta` byte with a nil entry, so they must nil-check the loaded entry pointer.

### RBMutex (`rbmutex.go`)
- **Zero-value safety**: Zero-value `RBMutex` is documented as usable and must behave like `sync.RWMutex` without taking the fast path or allocating tokens.
  - Check *every* site that sets `mu.rbias = 1` (`NewRBMutex`, `RLock` slow path, `TryRLock` slow path, `TryLock` rollback). Guard slow-path re-enabling with `len(mu.rslots) > 0` *first* so `time.Now()` is also kept off the zero-value path (PR #227).
- **Token lifecycle**: `RLock` and successful `TryRLock` may return a `nil` `*RToken` (slow path). Never signal success via non-nil token; always return/check the `bool` flag in `TryRLock`, and return pooled tokens to `rtokenPool` only when non-nil.

### Counter (`counter.go`)
- **Preserve self-balancing stripe assignment**: Do not re-randomize `ptoken.idx` unconditionally on every `Add` call — only re-randomize on CAS contention (PR #73).
- **Striped semantics**: A single stripe never reflects the global count; `Value()` sums all stripes and returns an estimate under concurrent updates (PR #115).

### Queues (`mpmcqueue.go`, `spscqueue.go`, `umpscqueue.go`)
- **GC reachability**: Dequeued slots must clear/zero stored values (`var zeroI I; slot.item = zeroI`) so popped pointers/slices do not remain reachable and leak memory. `MPMCQueue` and `SPSCQueue` do this in `TryDequeue`. `UMPSCQueue` needs the same: its current segment keeps dequeued values reachable until the consumer has read the whole segment, and finished value slices go to a `sync.Pool`. The fix is in PR #233, so check the current code instead of assuming it's there.
- **Capacity rounding & overflow**:
  - `MPMCQueue` rounds capacity up to the next power of 2 and validates `capacity >= 1` and `uint64(capacity) <= mpmcQueueMaxRequestedCapacity` (architecture-dependent via `bits.UintSize`).
  - `SPSCQueue` does *not* round capacity; preserve this documented distinction.
- **Single-consumer / single-producer contracts**: Both queues have plain fields that only one side may touch.
  - `SPSCQueue` (1P/1C): `ccachedIdx` belongs to the producer and `pcachedIdx` to the consumer.
  - `UMPSCQueue` (MP/1C): `readHead` and `readIdx` belong to the consumer, which also returns finished segments' value slices to a `sync.Pool`. Verify no data race with producers when these slices are reused.

## 2. Memory Layout, Padding, Inlining, and Hashing

- **Cache-line padding math (`cacheLineSize = 64`)**:
  - Whenever fields are added, removed, or reordered in padded structs (`MPMCQueue`, `slotPadded`, `SPSCQueue`, `UMPSCQueue`, `queueSegment`, `cstripe`, `ptoken`, `RToken`, `rslot`, `counterStripe`, `bucketPadded`), recalculate the padding byte size (PR #200).
  - For structs containing `sync.Mutex` (8 bytes with gc, with or without `-race`, but Go doesn't guarantee that: it's 32 bytes under TinyGo's multicore scheduler), pad to a cache-line multiple via `(cacheLineSize - unsafe.Sizeof(...)%cacheLineSize) % cacheLineSize` (PR #226).
  - Preserve `bucket` field order (`meta`, `entries`, `mu`, `next`): `mu` stays ahead of `next` to avoid false-sharing invalidation of the next bucket's hot read fields when `[]bucketPadded` has an 8-byte malloc header (PR #206).
  - Keep `mapTable` compact (avoid pushing it past 64 bytes on amd64, PR #202).
- **Inlining & escape analysis on hot paths**:
  - Extracting shared helpers out of `Map.Load` can defeat inlining and regress reads by 9–13% (PR #214). Keeping small hash logic inline in `Load` while the write/resize paths share a helper (`hashKey` in PR #214) is acceptable when backed by benchmarks.
  - Replacing direct `==` / `maphash.Comparable` with function pointers or relaxing `K comparable` typically prevents inlining and regresses all map ops (PR #155).
  - Verify `unsafe.Pointer` micro-optimizations actually beat what the Go compiler already generates (PR #193).
- **Hash function quality & safety**:
  - Integer fast-path hashing (`hashUint64`) must avoid trivial seed-independent collisions, XOR/additive differential bias (e.g., multiples of `2^k`, fixed low 32 bits, Snowflake-style IDs), and weak bit dispersion in both `h1 = hash >> 7` and `h2 = 0x80 | uint8(hash&0x7f)` (PR #199).
  - Never treat hash equality as key equality.
  - Unreachable branches in size/type switches (such as `default` in `toUint64`) should `panic("unreachable")`, never silently return `0` (PR #195).

## 3. Portability & Toolchain Constraints

- **32-bit (`GOARCH=386`)**:
  - 64-bit atomics (`atomic.LoadUint64`, `atomic.AddInt64`, etc.) require 8-byte alignment on 32-bit; prefer typed `atomic.Uint64` / `atomic.Int64` or guarantee struct alignment (PR #42).
  - Guard against `int` truncation when converting to/from `uint64` in bounds checks and tests; derive limits from `bits.UintSize`, not hardcoded `1 << 62` (PR #200).
- **Single CPU (`GOMAXPROCS=1`)**:
  - Yield with `runtime.Gosched()` in busy-spin loops (both production retry loops and test phase barriers) so single-core runs do not starve other goroutines (PR #214).
  - Goroutine counts derived from `GOMAXPROCS` in tests must be at least 1. `numGoroutines/2` is 0 on a single CPU, so no goroutines start and the test fails or checks nothing (PR #213).
- **Zero dependencies & Go 1.24+**:
  - Reject external dependencies in `go.mod` (keep `module github.com/puzpuzpuz/xsync/v4` and `go 1.24` stdlib-only).
  - Prefer stdlib intrinsics and Go 1.24 idioms (`bits.Len64`, `min`/`max`, `for range n`, `b.Loop()`, method values like `return m.Range` for `iter.Seq2`) over hand-rolled bit hacks or verbose wrappers (PR #179, #181, #200).

## 4. Testing Standards

- **Failure before fix**: Every bug fix needs a test that demonstrably fails on `main` and passes on the PR (PR #227).
- **Complete branch & interaction coverage**:
  - Panic/exit tests must assert the recovered panic value (so swallowing a panic cannot pass), test every distinct call site (existing key, missing key in non-full bucket, missing key in full bucket), and test `runtime.Goexit` (PR #210).
  - Concurrency tests for structural changes (like bucket unlinking or resize changes) must exercise concurrent `Stats()`, `Range()`, `RangeRelaxed()`, and `Clear()` under `-race` (PR #214).
  - Boundary tests must cover exact limits (e.g., an `MPMCQueue` with requested capacity `N` accepts `nextPowOf2(N)` items and rejects the next one, PR #200; 1/2/4/8-byte signed and unsigned integer keys including negative values, PR #195).
- **Goroutine-safe assertions**: Never call `t.Fatal`, `t.Fatalf`, `t.FailNow`, or `t.SkipNow` from spawned goroutines — use `t.Error`/`t.Errorf` (PR #80).
- **Reuse & encapsulation**:
  - Reuse existing file helpers (`reader`, `writer`, `optimisticReader`, `optimisticWriter` in `rbmutex_test.go`, `parallelRandMapStorer`/`parallelMapLoader` and `runParallel` for benchmarks in `map_test.go`, etc.) instead of duplicating concurrent hammer or benchmark code (PR #227).
  - Most tests live in `package xsync_test` (`umpscqueue_test.go` is the exception); expose internal test-only hooks through `export_test.go` rather than making helpers public in production files (PR #107).
  - When a test only exercises an internal helper via `export_test.go` (not the public race path), check whether a public reproducer is feasible or require a comment at the production call sites guarding the invariant (PR #214).

## 5. Documentation & API Discipline

- **Godoc completeness**: Every exported type, constant, option, and method must have accurate godoc.
- **Cross-doc consistency**: When behavior, guarantees, or caveats change, verify alignment across inline godoc, `doc.go`, `README.md`, and `example_test.go` (exact wording matters — e.g., zero-value behavior, capacity rounding, deadlock warnings on callbacks, deprecated aliases).
- **Comment hygiene**: Watch for copy-pasted symbol names (e.g., `Map` vs `All`, `ComputeV2` vs `Compute`), outdated algorithm descriptions, typos, and leftover application-specific comments (PR #76, #165, #168, #181, #209).
