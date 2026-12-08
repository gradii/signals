# Changelog

## Unreleased — `github.com/gradii/signals`

### Breaking Architecture Refactor

- Redesigned as an **explicit per-`Runtime` single-goroutine, zero-dependency Angular Signals** implementation (`package signals`, Go 1.27+) with **zero mutable package-level globals**:
  - Multiple independent `*signals.Runtime` instances (`signals.NewRuntime(...)`) can execute concurrently across separate goroutines without lock contention, while each `Runtime` remains 100% lock-free on its owning goroutine.
- Removed SolidJS-era `Owner`, `Context`, `PriorityHeap`, `SettledQueue`/`OnSettled`, `NewRenderEffect`, `Tracker`, `Wait(ctx)`, and hot-path `goid` dependencies.
- Added Angular-aligned primitives as Go 1.27 generic/regular methods on `*Runtime`:
  - `rt.NewSignal[T]` (`Get`, `Set`, `Update`, `AsReadonly`), `ReadonlySignal[T]`
  - `rt.NewComputed[T]` (`Get`) with lazy push-pull evaluation, panic/cycle memoization & recovery, and strict write prohibition (even inside `Untrack`)
  - `rt.NewLinkedSignal[T]`, `rt.NewLinkedSignalWithPrev[S, D]` (`LinkedSignal[T]`)
  - `rt.CreateWatch` (`Watch`), `rt.Effect` (`*EffectRef`), `rt.OnCleanup`, `rt.NewDestroyRef` (`*DestroyRef`), `rt.Untrack[T]`, `rt.UntrackDo`
  - `rt.Batch`, `rt.Flush`, `rt.SetScheduler`, and thread-safe per-Runtime `rt.ScheduleAsync` double-buffered inbox
  - `rt.NewResource[R, T]` / `rt.NewResourceWithOpt[R, T]` (`Resource[T]`, `ReadonlyResource[T]`) with automatic `context.Context` cancellation and lazy projection `Computed`s
  - Dual-source production (`*.go`, zero debug overhead) vs. `-race` / `-tags=sigdebug` (`*_debug.go`) full-defense contract & automatic first-use per-Runtime goroutine ownership guard (`CrossGoroutineError`)
