# `signals` Architectural Boundaries & Anti-Bloat Charter (Production vs. Debug Contract)

[简体中文](./design-boundaries.zh-CN.md) | **English** | [Back to Developer Guide](./guide.md)

This document defines the **complexity boundaries and defensive layering rules** of `github.com/gradii/signals`. It serves two purposes:
1. Keep the production reactive core as **lean, direct, and `defer`-free on hot paths** as upstream Angular Signals;
2. **Act as a binding charter for future development and code reviews (including AI deep reviews)**: explicitly documenting why "transactional graph rollback after `recover()`ing a contract-violating panic" is an **explicit non-goal** — these misuse cases are virtually impossible in well-formed code and **fail 100% of the time in debug/race builds (`-race` / `-tags=sigdebug`)**, so production code must never accumulate flags and `defer` patches to support recovering from them.

---

## 1. Three-Tier Defensive Architecture

Following Angular's `ngDevMode` and Rust's `debug_assert!` philosophy, runtime guarantees are separated into three tiers:

| Tier | Build Scope | Responsibility | Complexity & Hot-Path Budget |
| --- | --- | --- | --- |
| **L1: Pure Production Modules**<br>*(11 `<module>.go` files + `prod_test.go`, `//go:build !race && !sigdebug`)* | Default production builds | **1:1 Go port of Angular `ngDevMode = false`** (`api`, `runtime`, `equality`, `graph`, `signal`, `computed`, `linked_signal`, `untracked`, `watch`, `effect`, `resource`): canonical Push-Pull DAG algorithm, lazy derivations, domain-error memoization, core notification-phase read/write check, `100,000`-iteration `Flush` loop guard | **Zero debug-stub calls, zero no-op `defer`s, zero redundant nil/cross-instance checks, zero debug fields on `Runtime`**, **`0 allocs/op`** |
| **L2: Full-Defense Debug Replacement Modules**<br>*(11 `<module>_debug.go` files + `*_debug_test.go`, `//go:build race \|\| sigdebug`)* | `-race` or `-tags=sigdebug`<br>*(enabled in `go test -race` & CI)* | **11 physically separate maximum-defense replacement files**: `nil` receiver / zero-value struct / `nil` callback / cross-`Runtime` checks, graph & method goroutine ownership checks, `Resource` background `loader` guard, `Resource` `params` fatal rethrow (`isInParamsFunction` + `rethrowFatalErrors`), `Computed + Untrack` write & lifecycle block, `LinkedSignalOptions.Set` `rawSet` escape guard, `EqualFn`/`String()`/`Scheduler`/`DestroyRef` hook-scope & read-only side-effect blocks, full notification-phase lifecycle blocks | Isolated in 11 `*_debug.go` files with uncompromising checks; excluded completely from production compilation (**`0 ns`, `0 B`, `0 AST nodes`**) |
| **L3: Explicit Non-Goals** | **Unsupported** | **`recover()`ing a contract-violating L2 panic (or panicking `CreateWatch.schedule` hook / cyclic DAG) and expecting transactional dirty-flag rollback on the same `Runtime`** | **0 lines of production code** |

---

## 2. Why We Do Not Write Transactional Rollbacks for Contract-Violating Panics

Adversarial reviews often ask: *"What if a caller violates contract X inside hook Y, catches the resulting panic with `recover()`, and continues mutating the same `Runtime`?"*

Treating contract violations as recoverable database transactions forces per-node `defer` frames onto every `Signal.Set`, triples flag state, and doubles code size. The following **6 marginal scenarios** are governed strictly by L2 debug assertions (or standard DAG error caching) with **zero production rollback patches**:

1. **Calling `rt.OnCleanup` inside `EqualFn`, `String()`, `SetScheduler`, `DestroyRef`, or `drainInbox`**:
   - Pure comparators and formatters have no legitimate reason to register watcher cleanups.
   - **Production**: Uses plain `Untrack` (`activeConsumer = nil`), matching Angular's `untracked()`, without 13 `pauseReactiveContext()` wrappers (only `Watch.runCleanupUntracked` clears `executingWatch`).
   - **Debug (`-race` / `sigdebug`)**: Tracks `debugHookScope` and panics immediately with `"signals: illegal OnCleanup call inside EqualFn"`.
2. **Bypassing `Computed` purity via `rt.Untrack` (`Computed -> Untrack -> Signal.Set / Flush / Effect / Destroy`)**:
   - Direct writes inside `Computed` already fail in production via `activeConsumer` (`!allowWrites`). Wrapping side-effects inside `Untrack` within a `Computed` is caught 100% of the time under `-race` / `-tags=sigdebug` via `debug.computedDepth`, eliminating `Runtime.inComputedDepth`, per-recompute `defer`, and 15 production entry checks.
3. **`recover()`ing `*CrossGoroutineError` and continuing to use the `Runtime`**:
   - `*CrossGoroutineError` only exists in `-race` / `sigdebug` builds to report fatal data-race bugs. Production code carries zero `rec.(*CrossGoroutineError)` rollback branches.
4. **Panicking inside a low-level `CreateWatch` `schedule` callback (or destroying watchers mid-notification) and `recover()`ing**:
   - `Effect` uses built-in non-panicking `enqueueDefaultEffect`. `CreateWatch`'s `schedule` hook is a framework queue-insertion primitive that must not panic or mutate/destroy graph nodes (`Destroy` during `inNotificationPhase` is forbidden just like `Run`/`Flush`/`Batch`/`Get`/`Set`). `producerNotifyConsumers` and `consumerMarkDirty` remain a pure ~15-line `defer`-free loop with no `consumerMarkDirtyRecover`, `flagMustPoll`, or `flagDefaultEffect`.
5. **Expecting cyclic computations (`A -> B -> A`) to self-heal as mutable state**:
   - Cycles violate the DAG invariant (recording cycle back-edges would infinite-loop live consumer traversal). Aligned with Angular's `computed.ts`, `state == stateComputing` detects cycles and memoizes `stateErrored` without `flagCycleErrored` or `wasCycleErrored`.
6. **Domain Errors vs. Unhandled Effect Crashes**:
   - *Supported domain errors*: `Computed`/`LinkedSignal` derivation panics (cached in `stateErrored` until upstream dependencies change) and `Resource` `params`/`loader` failures (`ResourceError` state, error-safe `Get() (T, error)`).
   - *Non-transactional crashes*: Unhandled panics escaping terminal `Effect` callbacks preserve remaining queued items in `Flush()` / `DestroyRef.Destroy()`, without requiring multi-layered nested `Batch` compensation across unrelated constructors.

---

## 3. Code Review Checklist (Before Proposing Defensive Code)

1. **Is this a valid reactive data-flow bug or an illegal API misuse?**
   - Valid data-flow / GC issue -> solve structurally in L1 (e.g., store state once in `Resource` instead of scrubbing 5 duplicate `Computed` caches with `recover()`).
   - Illegal API misuse -> **implement exclusively in the corresponding module's `<module>_debug.go` (`//go:build race || sigdebug`) replacement file**, never by sprinkling empty stub calls or `defer`s across `<module>.go` production files.
2. **Does the proposal add a `defer` or new `nodeFlags` bit to `Signal.Get`, `Signal.Set`, `Computed.Get`, or `consumerMarkDirty` just to support `recover()`ing a contract violation?**
   - If yes, **reject it**.
3. **Does upstream Angular Signals need this mechanism?**
   - If neither upstream Angular nor Go's concurrency/type model (`*Runtime`, `ScheduleAsync`, `context.Context`, `valueState`) requires it, keep the simpler model.
