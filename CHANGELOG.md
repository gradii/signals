# Changelog

## Unreleased — `github.com/gradii/signals`

### Breaking Architecture Refactor

- Redesigned as a **pure single-goroutine, zero-dependency Angular Signals** implementation (`package signals`, Go 1.27+).
- Removed SolidJS-era `Owner`, `Runtime`, `Context`, `PriorityHeap`, `SettledQueue`/`OnSettled`, `NewRenderEffect`, `Tracker`, `Wait(ctx)`, and `goid` runtime dependencies.
- Added Angular-aligned primitives:
  - `Signal[T]` (`Get`, `Set`, `Update`, `AsReadonly`), `ReadonlySignal[T]`
  - `Computed[T]` (`Get`) with lazy push-pull evaluation, panic memoization, and strict write prohibition (even inside `Untrack`)
  - `LinkedSignal[T]` (`NewLinkedSignal`, `NewLinkedSignalWithPrev`)
  - `Watch` (`CreateWatch`), `Effect` (`*EffectRef`), `OnCleanup`, `DestroyRef` (`NewDestroyRef`), `Untrack`, `UntrackDo`
  - `Batch`, `Flush`, `SetScheduler`, and thread-safe `ScheduleAsync` double-buffered inbox
  - `Resource[T]` / `ReadonlyResource[T]` (`NewResource`, `NewResourceWithOpt`) with automatic `context.Context` cancellation and lazy projection `Computed`s
  - Zero-cost production no-op / `-race` & `-tags=sigdebug` ownership guard (`BindGoroutine`, `UnbindGoroutine`, `CrossGoroutineError`)
