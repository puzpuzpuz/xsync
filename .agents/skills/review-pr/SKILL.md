---
name: review-pr
description: >-
  Review pull requests in the xsync Go concurrency library with maintainer-level
  rigor. Use when asked to review a PR, inspect a branch or diff against main,
  evaluate a bug fix or performance optimization, or prepare GitHub review
  feedback for xsync.
---

# Reviewing xsync Pull Requests

Perform a hands-on, evidence-backed code review tailored to `xsync` (zero-dependency, Go 1.24+ concurrent data structures). Verify claims locally with tests, `-race`, `GOARCH=386`, `GOMAXPROCS=1`, and `benchstat` rather than trusting PR descriptions alone.

For deep data-structure invariants, concurrency traps, and historical PR lessons, read [review-checklist.md](./references/review-checklist.md).

## Workflow

### 1. Gather PR Context and Check Scope

Inspect the PR metadata, discussion, linked issues, and full diff:

```bash
gh pr view <PR> --json title,body,author,files,reviews,comments,mergeable,statusCheckRollup
gh api 'repos/{owner}/{repo}/pulls/<PR>/comments' --paginate --jq '.[] | "\(.user.login) \(.path):\(.line // .original_line): \(.body)"'
gh pr diff <PR>
```

The `gh api` call lists the inline review comments, which `gh pr view` leaves out. Prefer `--json` over `gh pr view --comments`: older `gh` versions fail on the latter with a "Projects (classic)" GraphQL error.

Check scope before diving into line-by-line review:

- **Single cohesive purpose**: Flag PRs that mix unrelated optimizations, combine refactors with subtle concurrency changes, or include drive-by edits (for example, touching diagnostic `Stats()` or unrelated atomic loads in an optimization PR). Recommend splitting when changes carry independent concurrency or performance risks.
- **Real problem, not cosmetics**: Push back on cosmetic refactors framed as bug fixes (for example, changes where `go vet ./...` already passes and no bug exists).
- **Existing API fit**: For new exported methods or types, check whether existing APIs (such as `Map.Compute` with `ComputeOp`) already cover the use case, whether naming matches sibling types (`Enqueue`/`Dequeue`, `Try*`, `All`/`AllRelaxed`), and whether `go.mod` remains zero-dependency and `go 1.24`.

### 2. Check Out Safely and Run the Verification Matrix

Prefer temporary `git worktree`s (or clean checkouts) so the user's working tree is never disturbed, and remove them when finished. The second one is the `main` commit the PR is based on, for before/after reproduction and benchmarks:

```bash
git fetch origin main
git fetch origin pull/<PR>/head
git worktree add --detach /tmp/xsync-pr-<PR> FETCH_HEAD
git worktree add --detach /tmp/xsync-base-<PR> "$(git merge-base origin/main FETCH_HEAD)"
```

Check how far the PR is behind `main`, since checks on an old branch say nothing about the code added to `main` later:

```bash
git log --oneline "$(git -C /tmp/xsync-pr-<PR> rev-parse HEAD)..origin/main" -- '*.go'
```

If `mergeable` is `CONFLICTING`, ask for a rebase, treat local results as provisional, and check whether the change also has to cover code paths that only exist on `main` (for example, PR #214 was based on a commit without `doComputeUnsafe`, so it didn't touch that delete path). If the PR is behind but merges cleanly, run `git -C /tmp/xsync-pr-<PR> merge --no-edit origin/main` and repeat the tests. Do that last, because the before/after and benchmark comparisons need the original PR commit.

The commands below run the PR's code on this machine. For PRs from outside contributors, read the diff first and look for anything a data structure change doesn't need: file, network or process access, `init()` or `TestMain` functions, and `go.mod` changes (`replace`, `toolchain`, new dependencies). If something looks off, stop and tell the user before running it.

Run the full verification matrix inside the PR checkout (matches `.github/workflows/` plus single-CPU checks):

```bash
go vet ./...
go test -v ./...
go test -timeout 10m -race ./...
GOARCH=386 go test ./...
GOMAXPROCS=1 go test -count=1 -race -run <AffectedTests> ./...
```

Notes:
- **`GOARCH=386` is mandatory**: Contributors on arm64/amd64 frequently miss 32-bit `int` truncation/overflow and 8-byte alignment panics for 64-bit atomics. Running these tests takes a host that can execute 386 binaries, such as linux/amd64. Elsewhere (Go has no `darwin/386` port at all), compile them with `GOOS=linux GOARCH=386 go test -c -o /dev/null .` and say in the review that they were built but not run.
- **`GOMAXPROCS=1` catches spin starvation**: Concurrent tests or production spin loops without `runtime.Gosched()` can hang or crawl on 1 CPU. Keep `-count=1`: Go's test cache ignores `GOMAXPROCS`, so without it the command may just print the `(cached)` result of an earlier multi-CPU run. Don't replace the variable with `-cpu=1`, which is applied after package-level values such as `maxResizeHelpers` are computed.
- **Bug fixes require before/after reproduction**: Copy the PR's changed `_test.go` files into `/tmp/xsync-base-<PR>` and run the new regression test there (or verify how it fails before the fix) to confirm it actually fails without the patch and passes with it. The failure must come from the test itself: a build error on the base (for example, `export_test.go` exposing a helper that only the PR has) also exits with a non-zero code, but reproduces nothing. In that case, copy only the regression test and the helpers it needs. If a PR claims to fix a race, panic, or leak, try to write or mentally construct a tight reproducer (including concurrent `Stats()`, `RangeRelaxed()`, `Clear()`, or `runtime.Goexit` where relevant).

### 3. Verify Performance Claims and Regressions

Run benchmarks whenever a PR claims a speedup, modifies any hot path, changes struct layout/padding, or adds safeguards (`defer`, extra checks, helper calls) on operations called in tight loops.

1. **Benchmark against `main` using the repository's own benchmarks**, not only custom microbenchmarks from the PR description. Collect 6 to 10 runs per side with `-benchmem`, alternating between the two sides so that thermal and background noise affects both equally, and compare with `benchstat`. Pick only the benchmarks relevant to the change: one run of the whole `Map` list takes over a minute per side:

   ```bash
   # Relevant repo benchmarks by component:
   # Map:        BenchmarkMap_NoWarmUp|BenchmarkMap_WarmUp|BenchmarkMapInt_|BenchmarkMapCompute|BenchmarkMapRange|BenchmarkMapRangeDelete|BenchmarkMapRangeRelaxed|BenchmarkMapParallelRehashing|BenchmarkMapDeleteMatching|BenchmarkMapAlign_|BenchmarkMapSizing
   # Map memory: BenchmarkMapMemoryFootprint (reports heap-B/map; use for layout changes, with -benchtime=1x)
   # RBMutex:    BenchmarkRBMutex
   # Counter:    BenchmarkCounter
   # MPMCQueue:  BenchmarkMPMCQueue
   # SPSCQueue:  BenchmarkSPSCQueue
   # UMPSCQueue: BenchmarkChanVsUMPSCQueue
   rm -f /tmp/xsync-bench-<PR>-*.txt
   for i in $(seq 10); do
     (cd /tmp/xsync-base-<PR> && go test -run=^$ -bench='<Pattern>' -benchmem . >> /tmp/xsync-bench-<PR>-main.txt)
     (cd /tmp/xsync-pr-<PR> && go test -run=^$ -bench='<Pattern>' -benchmem . >> /tmp/xsync-bench-<PR>-pr.txt)
   done
   go run golang.org/x/perf/cmd/benchstat@latest /tmp/xsync-bench-<PR>-main.txt /tmp/xsync-bench-<PR>-pr.txt
   ```

2. **Check unaffected paths and trade-offs**:
   - Verify safeguards for user callbacks (e.g., `Compute`, `LoadOrCompute`) do not regress internal fast paths (`Load`, `Store`, `LoadOrStore`, `LoadAndStore`, `Delete`).
   - Watch both `ns/op` and `allocs/op` / `B/op`, including churn cases (for example, repeated `Delete` + `Store` on overflow buckets) as well as steady-state throughput.
   - Question any claimed delta that does not match the diff (for example, a reported speedup on `reads=100%` when the diff does not touch `Load`).
   - Remember cache-line differences: 64 bytes on x86 vs 128 bytes on Apple Silicon. A change that wins on M-series can regress on x86 if a hot struct (like `mapTable`) grows past 64 bytes.
3. **Inspect compiler output on hot-path edits** when inlining, escape analysis, or bounds-check elimination (BCE) is relevant. Filter the output by file and line range, since unfiltered `-m` prints over 10,000 lines and body diagnostics do not include the enclosing function name:

   ```bash
   go test -gcflags="-m" -run=^$ . 2>&1 | awk -F: '$1 == "./<File>.go" && $2 >= <StartLine> && $2 <= <EndLine>' | sort -u
   go test -gcflags="-d=ssa/check_bce/debug=1" -run=^$ . 2>&1 | grep '^\./<File>\.go:' | sort -u
   ```

Reject added `unsafe` complexity or readability trade-offs if gains fall within noise on the project's benchmarks.

### 4. Audit Code, Tests, and Docs

Read [review-checklist.md](./references/review-checklist.md) and systematically check every applicable area:

1. **Concurrency & memory safety**: Lock-free readers (`Load`, `RangeRelaxed`, `Stats`, optimistic read-only paths) vs concurrent mutations/unlinking/resizing; atomic vs plain access consistency; lock release on both `panic` and `runtime.Goexit`; zero-value state transitions; GC reachability of dequeued/deleted values.
2. **Memory layout & hashing**: `cacheLineSize` (64B) padding math after any field addition/reordering; no assumption that `sync.Mutex` is 8 bytes on every toolchain; `bucket` field order (`mu` before `next`); hash quality against structured/adversarial keys and `h1`/`h2` bit mixing.
3. **32-bit, race, and single-CPU portability**: `bits.UintSize`-aware bounds checks, 8-byte alignment for 64-bit atomics, `runtime.Gosched()` in spin loops.
4. **Tests**: Regression test fails on `main`, covers all call sites/branches and edge cases (e.g., panic value assertion, `runtime.Goexit`, 1/2/4/8-byte integer keys, boundary capacity `N` vs `N+1`, concurrent `Stats`/`RangeRelaxed`), never calls `t.Fatal`/`t.Fatalf` from non-main goroutines (use `t.Error`/`t.Errorf`), reuses existing test helpers and modern Go 1.24 idioms (`for range n`, `b.Loop()`), keeps internal test hooks unexported via `export_test.go`.
5. **Docs & comments**: Exported symbols have godoc; behavioral changes update godoc, `doc.go`, `README.md`, and `example_test.go` consistently; subtle lock/ordering/lifecycle invariants are explained in concise comments; no stale or application-specific comments.

### 5. Deliver the Review

Structure the review concisely, matching `xsync`'s maintainer style:

- **Verdict & local verification summary**: State clearly what you verified locally (`go vet`, `go test`, `-race`, `GOARCH=386`, `GOMAXPROCS=1`, before/after repro, and a compact `benchstat` table with hardware/OS/Go version if benchmarked).
- **Blocking issues**: Correctness bugs, panics, data races, lock leaks, 32-bit failures, unverified/regressing perf changes, breaking API issues, or critical test gaps. Include exact `file:line`, explain the failure scenario concretely, and provide a minimal suggested fix when clear.
- **Minor / optional nits**: Clearly mark non-blocking items (code deduplication, helper reuse, loop/benchmark idioms, doc wording consistency, small comments) as optional nits.
- **Tone**: Direct, technical, constructive, and appreciative of the contribution. Avoid bikeshedding or restating obvious code.

**Do not post reviews or comments to GitHub unless the user explicitly asks to submit them.** Default to presenting the review in the conversation (and offer ready-to-post comment drafts if helpful).

Clean up the temporary worktrees and benchmark results when done. `--force` is needed because git refuses to remove a worktree with modified or untracked files, such as the copied tests:

```bash
git worktree remove --force /tmp/xsync-pr-<PR>
git worktree remove --force /tmp/xsync-base-<PR>
rm -f /tmp/xsync-bench-<PR>-*.txt
```
