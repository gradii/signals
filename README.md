# signals

**English** | [简体中文](./README.zh-CN.md)

Zero-dependency, zero-allocation, per-`Runtime` single-goroutine push-pull reactive signals for Go 1.27+ (aligned with Angular Signals' reactive graph, `LinkedSignal`, `Watch`/`Effect`, and concurrent `Resource`, with **zero mutable package-level globals**).

📖 **Documentation**:
- **[🤖 AI Coding Assistant & Debug Quick Reference (`llms.txt`)](./llms.txt)** — **Compact LLM-ready specification, mandatory `-tags=sigdebug` / `-race` debug workflow, and panic troubleshooting table for downstream projects**
- **[Developer Guide & Architecture Manual (`docs/guide.md`)](./docs/guide.md)** — In-depth architecture, full API reference, concurrency contract, memory layout, and FAQ
- **[Architectural Boundaries & Anti-Bloat Charter (`docs/design-boundaries.md`)](./docs/design-boundaries.md)** — Angular-aligned 11-module `<module>.go` vs. `<module>_debug.go` three-tier contract and code review charter
- **[详细中文使用指南与架构手册 (`docs/guide.zh-CN.md`)](./docs/guide.zh-CN.md)** — 完整的中文架构原理、API 详解、并发规范、内存布局与 FAQ
- **GoDoc Reference ([`doc.go`](./doc.go) & [`example_test.go`](./example_test.go))** — Run `go doc github.com/gradii/signals` for package documentation and runnable examples

## Highlights

- **Explicit `*Runtime` Isolation & Zero Globals**: Every reactive graph lives inside an explicit `rt := signals.NewRuntime()`. Separate `Runtime` instances share **zero** mutable global state and run concurrently across separate goroutines (`t.Parallel()`, multi-session TUIs, SSR workers, actors) with zero lock contention, while each `Runtime` is 100% lock-free on its owning goroutine.
- **Glitch-Free Two-Phase Push-Pull**: Eager dirty-flag propagation paired with lazy versioned (`version` + `rt.graphEpoch`) polling guarantees diamond-consistent derived values without redundant recomputations.
- **Automatic Non-Live GC**: `Computed` and `LinkedSignal` nodes only attach reverse subscriber links while actively observed by a live `Watch` / `Effect`; unreferenced derived signals are garbage-collected automatically with no `Destroy()` required.
- **Compact Footprint & Zero Steady-State Allocations**:
  - `Signal[int]`: **72 B** (1 heap allocation)
  - `Computed[int]`: **240 B** (1 heap allocation)
  - `EffectRef`: **224 B** (1 heap allocation)
  - Steady-state `Signal.Set`, `Computed.Get`, `LinkedSignal` resets, `AsReadonly()`, `SetScheduler` wakeups, and `rt.Flush()`: **`0 B/op, 0 allocs/op`**
- **Concurrent Background I/O via `rt.NewResource` & `rt.ScheduleAsync`**: Offload async work to background goroutines with automatic `context.Context` cancellation and per-Runtime single-mutex double-buffered delivery back to the owning goroutine's `rt.Flush()`.
- **WebAssembly Ready**: Builds cleanly on native platforms and `GOOS=js GOARCH=wasm`.

## Installation

```bash
go get github.com/gradii/signals
```

## Quick Start

```go
package main

import (
	"fmt"

	"github.com/gradii/signals"
)

func main() {
	rt := signals.NewRuntime()

	count := rt.NewSignal(1)
	double := rt.NewComputed(func() int {
		return count.Get() * 2
	})

	destroyRef := rt.NewDestroyRef()
	defer destroyRef.Destroy()

	rt.Effect(func() {
		v := double.Get()
		fmt.Println("double =", v)
		rt.OnCleanup(func() {
			// Runs untracked before next effect execution or on Destroy().
		})
	}, signals.EffectOptions{DestroyRef: destroyRef})

	rt.Batch(func() {
		count.Set(2)
		count.Update(func(c int) int { return c + 3 })
	})
	// Output:
	// double = 2
	// double = 10
}
```

## Core API (`*signals.Runtime`)

| Method / Function | Description |
| --- | --- |
| `signals.NewRuntime(opts...)` | Creates an isolated single-goroutine reactive `*Runtime` (optional `Scheduler` and debug `OwnerCheck` / `signals.SerialGoroutines`). |
| `rt.NewSignal(initial, opts...)` | Writable reactive value (`Get()`, `Set(v)`, `Update(fn)`, `AsReadonly()`). |
| `rt.NewComputed(fn, opts...)` | Strictly read-only, lazily memoized derivation (`Get()`). Panics on internal signal writes. |
| `rt.NewLinkedSignal(fn, opts...)` | Writable derived signal that resets automatically when upstream dependencies change. |
| `rt.NewLinkedSignalWithPrev(src, fn, opts...)` | Writable derived signal receiving previous `{Source, Value}` state across upstream resets. |
| `rt.Effect(fn, opts...)` / `rt.OnCleanup(fn)` | Reactive side-effect returning `*EffectRef` (`Destroy()`), with per-run `rt.OnCleanup` and `*DestroyRef` grouping. |
| `rt.CreateWatch(fn, schedule, allowWrites)` | Low-level watcher primitive (`Notify()`, `Run()`, `Cleanup()`, `Destroy()`). |
| `rt.NewDestroyRef()` | Teardown collector (`OnDestroy(fn)`, `Destroy()`) bound to `rt`. |
| `rt.Untrack(fn)` / `rt.UntrackDo(fn)` | Execute reads without recording dependencies on `rt`'s active consumer. |
| `rt.Batch(fn)` / `rt.Flush()` | Coalesce multiple writes and drain pending async deliveries + dirty effects in FIFO waves. |
| `rt.SetScheduler(onSchedule)` | Hook `rt.Flush()` into an external UI, WASM, or game frame loop (`onSchedule(rt.Flush)`). |
| `rt.ScheduleAsync(fn)` | Thread-safe inbox to post mutations from background goroutines to run during the next `rt.Flush()`. |
| `rt.NewResource` / `rt.NewResourceWithOpt` | Reactive async loader running in a background goroutine with automatic `context.Context` cancellation. |

## Concurrency & Event-Loop Integration

Each `*signals.Runtime` follows a strict **single-goroutine ownership contract** (while multiple independent `*signals.Runtime` instances can run in parallel on separate goroutines):

1. **Never** call `Get()`, `Set()`, `Update()`, `rt.Effect()`, or `rt.Flush()` on a `Runtime` directly from another goroutine.
2. **Reading in background goroutines**: read plain Go values on `rt`'s owning goroutine first (or inside a `Resource` `params` function) and pass those plain values into the worker goroutine.
3. **Writing from background goroutines**: use `rt.NewResource` or enqueue a callback via `rt.ScheduleAsync(func() { sig.Set(val) })`, which executes safely on the owning goroutine when `rt.Flush()` runs (note: `Scheduler` is invoked on the posting background goroutine solely to send a thread-safe wakeup notification — never call `flush()` synchronously inside `Scheduler` from a background goroutine; see [`docs/guide.md` §2.7](./docs/guide.md#27-batch-flush--setscheduler-five-standard-flushing-patterns) for all 5 flushing patterns).

```go
wake := make(chan struct{}, 1)
rt := signals.NewRuntime(signals.RuntimeOptions{
	Scheduler: func(_ func()) {
		select {
		case wake <- struct{}{}:
		default:
		}
	},
})

userID := rt.NewSignal(42)
profile := rt.NewResource(
	userID.Get, // Tracked synchronously on rt's owning goroutine
	func(ctx context.Context, id int) (string, error) {
		// Runs concurrently in a background goroutine; ctx cancels automatically if userID changes!
		return fetchUserProfile(ctx, id)
	},
	signals.ResourceOptions[string]{DefaultValue: "loading..."},
)
defer profile.Destroy()

// In your main event / render loop:
for {
	select {
	case <-wake:
		rt.Flush()
	case <-quit:
		return
	}
}
```

## 🤖 Full-Defense Debug Mode & AI Assistant Guide (`-tags=sigdebug` / `-race`)

`signals` compiles **two physically separate module implementations**: default production builds (`!race && !sigdebug`) compile 1:1 Angular-aligned zero-guard files (`0 ns`, `0 B`, full Go AST inlining), whereas **`-tags=sigdebug` or `-race`** swaps in 11 full-defense `*_debug.go` replacement modules catching cross-goroutine access, `Resource` `loader` signal access, zero-value structs, `Computed + Untrack` writes/side-effects, `Resource` `params` side-effects, read-only `EqualFn`/`String()` violations, and notification-phase hazards immediately.

**Downstream projects and AI coding assistants should ALWAYS test and debug with `-tags=sigdebug` or `-race`** (goroutine ownership locks automatically on first reactive operation by default; for CGo main-thread callback engines such as Godot/`graphics.gd`, `iter.Pull`, or serial actors where `goid` rotates serially, pass `RuntimeOptions{OwnerCheck: signals.SerialGoroutines}` or a custom main-thread predicate):

```bash
go test -tags=sigdebug ./...                      # Full contract + goroutine ownership checks (no CGO required)
go test -race ./...                               # Go Race Detector + full signals contract checks
GOOS=js GOARCH=wasm go test -tags=sigdebug ./...  # Full contract checks on single-threaded WebAssembly
go run -tags=sigdebug .                           # Local development & debugging runs
```

> 💡 **For AI Coding Assistants**: This module ships an industry-standard **[`llms.txt`](./llms.txt)** at the module root (included automatically in `$GOMODCACHE`) and documents debug flags directly in `go doc github.com/gradii/signals`. Downstream repos can also copy the 2-line rule snippet from [`llms.txt` §5](./llms.txt) into their `AGENTS.md` / `CLAUDE.md`.
