# Changelog

## [0.2.2] - 2026-12-08

### Features
- **Configurable Debug Ownership Policy (`RuntimeOptions.OwnerCheck` & `signals.SerialGoroutines`)**:
  - Added `RuntimeOptions.OwnerCheck func() bool` and built-in `signals.SerialGoroutines` for CGo main-thread callback engines (such as Godot/`graphics.gd`, macOS Cocoa, GTK/Qt), Go `iter.Pull` coroutines, and serial actor pools where callbacks execute serially across rotating Go goroutine IDs.
  - `OwnerCheck: signals.SerialGoroutines` permits serial goroutine rotation under `-tags=sigdebug` and `-race` while strictly blocking concurrent overlapping reactive calls (via lock-free packed `(depth << 44) | gid` atomic CAS) and `Resource` background `loader` signal access.
  - Custom `OwnerCheck` predicates (e.g., OS main-thread assertions) enable serial goroutine rotation while catching off-thread access even when the `Runtime` is idle between frames (`CrossGoroutineError.OwnerCheckFailed`).
  - Completely ignored in production builds (`!race && !sigdebug`) with `0 B` struct overhead and `0 ns` runtime cost.

## [0.2.1] - 2026-12-08

### Highlights & Architecture
- **1:1 Angular Production Core vs. Full-Defense Debug Replacement Modules (`-tags=sigdebug` / `-race`)**:
  - Split the entire package into **11 zero-guard production modules** (`api.go`, `runtime.go`, `equality.go`, `graph.go`, `signal.go`, `computed.go`, `linked_signal.go`, `untracked.go`, `watch.go`, `effect.go`, `resource.go` under `!race && !sigdebug`) and **11 full-defense debug replacement modules** (`*_debug.go` under `race || sigdebug`).
  - Production builds carry zero debug fields, zero stub calls, and zero extra `defer`s for maximum Go AST inlining and **`0 B/op, 0 allocs/op`** steady-state performance (`~3.3 ns/op` clean `Computed.Get`, `~28.6 ns/op` `Signal.Set` + `Computed.Get`).
- **Zero-Boilerplate Automatic Goroutine Ownership Locking**:
  - Removed `BindGoroutine` / `UnbindGoroutine` boilerplate; under `-tags=sigdebug` or `-race`, the first reactive operation on each `*signals.Runtime` automatically and permanently locks the calling goroutine as its sole legal owner via atomic CAS (`*CrossGoroutineError`).
- **AI-Readable Documentation (`llms.txt`) & Architectural Boundaries Charter**:
  - Added [`llms.txt`](./llms.txt), updated `go doc`, bilingual guides (`docs/guide*.md`), and formal Production vs. Debug charter (`docs/design-boundaries*.md`).
- **Explicit Per-`Runtime` Single-Goroutine Angular Signals Engine (Go 1.27+)**:
  - Zero mutable package-level globals: independent `*signals.Runtime` instances execute concurrently across goroutines without lock contention.
  - Full Angular-aligned primitive set on `*Runtime`: `NewSignal`, `NewComputed`, `NewLinkedSignal`, `NewLinkedSignalWithPrev`, `Effect`, `CreateWatch`, `OnCleanup`, `NewDestroyRef`, `Untrack`, `UntrackDo`, `Batch`, `Flush`, `SetScheduler`, `ScheduleAsync`, `NewResource`, and `NewResourceWithOpt`.

### Bug Fixes
- Fixed `Resource.Reload()` dropping `ResourceResolved` / `ResourceLocal` values and firing a duplicate background load when an upstream signal updates without changing the projected `params()` result.
- Fixed `rt.debug.hookScope` leaking into synchronous downstream or newly created `Watch.Run()` / `Effect` executions and falsely panicking on valid `rt.OnCleanup` calls.
- Closed debug contract-guard gaps so zero-value receivers, `nil` callbacks, `rt.Batch`, and cross-`Runtime` violations inside `Resource` `params()` or background `loader()` always fail fast instead of being swallowed into `ResourceError`.
