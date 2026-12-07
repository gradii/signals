# signals

**English** | [简体中文](./README.zh-CN.md)

Zero-dependency, zero-allocation, single-goroutine push-pull reactive signals for Go 1.27+ (1:1 aligned with Angular Signals' reactive graph, `LinkedSignal`, `Watch`/`Effect`, and concurrent `Resource`).

📖 **Documentation**:
- **[Developer Guide & Architecture Manual (`docs/guide.md`)](./docs/guide.md)** — In-depth architecture, full API reference, concurrency contract, memory layout, and FAQ
- **[详细中文使用指南与架构手册 (`docs/guide.zh-CN.md`)](./docs/guide.zh-CN.md)** — 完整的中文架构原理、API 详解、并发规范、内存布局与 FAQ
- **GoDoc Reference ([`doc.go`](./doc.go) & [`example_test.go`](./example_test.go))** — Run `go doc github.com/gradii/signals` for package documentation and runnable examples

## Highlights

- **Pure Single-Goroutine & Lock-Free Graph**: Zero `Owner` trees, zero `Runtime` singletons, zero `goid` lookups, and zero mutexes on reactive reads, writes, derivations, or effect flushes.
- **Glitch-Free Two-Phase Push-Pull**: Eager dirty-flag propagation paired with lazy versioned (`version` + `graphEpoch`) polling guarantees diamond-consistent derived values without redundant recomputations.
- **Automatic Non-Live GC**: `Computed` and `LinkedSignal` nodes only attach reverse subscriber links while actively observed by a live `Watch` / `Effect`; unreferenced derived signals are garbage-collected automatically with no `Destroy()` required.
- **Cache-Line Compact & Zero Steady-State Allocations**:
  - `Signal[int]`: **64 B** (1 cache line, 1 heap allocation)
  - `Computed[int]`: **232 B** (1 heap allocation)
  - `EffectRef`: **216 B** (1 heap allocation)
  - Steady-state `Signal.Set`, `Computed.Get`, `LinkedSignal` resets, `AsReadonly()`, and `Flush()`: **`0 B/op, 0 allocs/op`**
- **Concurrent Background I/O via `Resource` & `ScheduleAsync`**: Offload async work to background goroutines with automatic `context.Context` cancellation and single-mutex double-buffered delivery back to the owning goroutine's `Flush()`.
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
	// Optional: pin strict single-goroutine ownership checks under -race or -tags=sigdebug (no-op in release builds).
	signals.BindGoroutine()

	count := signals.NewSignal(1)
	double := signals.NewComputed(func() int {
		return count.Get() * 2
	})

	destroyRef := signals.NewDestroyRef()
	defer destroyRef.Destroy()

	signals.Effect(func() {
		v := double.Get()
		fmt.Println("double =", v)
		signals.OnCleanup(func() {
			// Runs untracked before next effect execution or on Destroy().
		})
	}, signals.EffectOptions{DestroyRef: destroyRef})

	signals.Batch(func() {
		count.Set(2)
		count.Update(func(c int) int { return c + 3 })
	})
	// Output:
	// double = 2
	// double = 10
}
```

## Core API

| Primitive | Description |
| --- | --- |
| `NewSignal(initial, opts...)` | Writable reactive value (`Get()`, `Set(v)`, `Update(fn)`, `AsReadonly()`). |
| `NewComputed(fn, opts...)` | Strictly read-only, lazily memoized derivation (`Get()`). Panics on internal signal writes. |
| `NewLinkedSignal(fn, opts...)` | Writable derived signal that resets automatically when upstream dependencies change. |
| `NewLinkedSignalWithPrev(src, fn, opts...)` | Writable derived signal receiving previous `{Source, Value}` state across upstream resets. |
| `Effect(fn, opts...)` / `OnCleanup(fn)` | Reactive side-effect returning `*EffectRef` (`Destroy()`), with per-run `OnCleanup` and `*DestroyRef` grouping. |
| `CreateWatch(fn, schedule, allowWrites)` | Low-level watcher primitive (`Notify()`, `Run()`, `Cleanup()`, `Destroy()`). |
| `Untrack(fn)` / `UntrackDo(fn)` | Execute reads without recording dependencies on the active consumer. |
| `Batch(fn)` / `Flush()` | Coalesce multiple writes and drain pending async deliveries + dirty effects in FIFO waves. |
| `SetScheduler(onSchedule)` | Hook `Flush()` into an external UI, WASM, or game frame loop (`onSchedule(Flush)`). |
| `ScheduleAsync(fn)` | Thread-safe inbox to post mutations from background goroutines to run during the next `Flush()`. |
| `NewResource` / `NewResourceWithOpt` | Reactive async loader running in a background goroutine with automatic `context.Context` cancellation. |

## Concurrency & Event-Loop Integration

`signals` follows a strict **single-goroutine ownership contract**:

1. **Never** call `Get()`, `Set()`, `Update()`, `Effect()`, or `Flush()` directly from another goroutine.
2. **Reading in background goroutines**: read plain Go values on the owning goroutine first (or inside a `Resource` `params` function) and pass those plain values into the worker goroutine.
3. **Writing from background goroutines**: use `NewResource` or enqueue a callback via `signals.ScheduleAsync(func() { sig.Set(val) })`, which executes safely on the owning goroutine when `signals.Flush()` runs.

```go
wake := make(chan struct{}, 1)
signals.SetScheduler(func(_ func()) {
	select {
	case wake <- struct{}{}:
	default:
	}
})

userID := signals.NewSignal(42)
profile := signals.NewResource(
	userID.Get, // Tracked synchronously on the owning goroutine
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
		signals.Flush()
	case <-quit:
		return
	}
}
```

## Debug Ownership Guard (`-race` / `-tags=sigdebug`)

When built with `-race` or `-tags=sigdebug`, calling `signals.BindGoroutine()` on your main loop goroutine enables strict ownership verification: any accidental direct signal read/write from a `Resource` loader or background goroutine immediately panics with `*signals.CrossGoroutineError`. In standard production builds, all guard hooks compile down to empty inlined no-ops (`0 ns`, `0 B`).
