# Changelog

## [0.1.0](https://github.com/gradii/signals/compare/v0.1.0...v0.1.0) (2026-12-08)


### ⚠ BREAKING CHANGES

* new public api

### Features

* add owner.OnDispose ([6e6ccc2](https://github.com/gradii/signals/commit/6e6ccc24248411e32d3ac20bb4cf7ee3af1d3171))
* contexts ([a6d47b9](https://github.com/gradii/signals/commit/a6d47b95ba1dd1c944f5c16f706a08c8b2b241bb))
* owner.run error return ([b711818](https://github.com/gradii/signals/commit/b7118182682affa814fab816e5b1b70190026cbf))
* render effects & on settled ([6df905a](https://github.com/gradii/signals/commit/6df905a6eb3610c68d3821a31caf542ba43d56f7))
* **runtime:** explicit Go 1.27 Runtime, push-pull graph, and concurrency fixes ([f80f0fa](https://github.com/gradii/signals/commit/f80f0facf7344b3346e9af274ff6fb5847a49456))
* **signal:** custom predicate ([1725101](https://github.com/gradii/signals/commit/17251018b48a6ee3bd1d88cf056c0ef97cd4f966))
* **signals:** introduce mandatory *Runtime and remove global reactive state ([11f5865](https://github.com/gradii/signals/commit/11f5865740721b39643b773ff0b87fb5c53d9575))
* **signals:** pure single-goroutine Angular Signals architecture ([64fd61a](https://github.com/gradii/signals/commit/64fd61aa7a2033cde12470ed4d4070c384474c06))
* **signals:** simplify Effect/CreateWatch to func() with package-level OnCleanup ([d46c7c0](https://github.com/gradii/signals/commit/d46c7c056209df62a97a48b811eb3619f9b819e3))
* **signals:** zero-alloc reactive graph, read-only lazy Computed, and LinkedSignal ([1d23765](https://github.com/gradii/signals/commit/1d23765a8eee7b08c7c3d6e93b3a423454e3eb3a))


### Bug Fixes

* avoid uneeded propagations ([94438dd](https://github.com/gradii/signals/commit/94438dd24c5cf091541a5018434089843545e403))
* batch from another runtime ([a827198](https://github.com/gradii/signals/commit/a8271984b06c3e31266ddbf093f986bbf59b2fd2))
* children using wrong owner in goroutine ([4a04aaa](https://github.com/gradii/signals/commit/4a04aaa7dbf2e009e67289941a97d8f965ff940c))
* disposing computed with same deps ([bd0ef55](https://github.com/gradii/signals/commit/bd0ef55fecd479611670b3e95394430b6f42e63b))
* effect panics not cought ([a094447](https://github.com/gradii/signals/commit/a094447f6e37399e3c904667c6905e05a809a1e1))
* effects not diposed in owner ([754cf2a](https://github.com/gradii/signals/commit/754cf2ac5849349ee8f8dc0c41397ba2960bace6))
* interleaving contexts ([337d392](https://github.com/gradii/signals/commit/337d3928be14070307e79fa87def953e123727df))
* nested owners tracking ([adc498f](https://github.com/gradii/signals/commit/adc498f647193b0b4ad0f5d13ecf1298a9f543af))
* **owner:** r/w races ([#1](https://github.com/gradii/signals/issues/1)) ([b5f1542](https://github.com/gradii/signals/commit/b5f15421cf6c23a8ce04b349802c3aa95da22404))
* racondition & goroutine isolation ([e491448](https://github.com/gradii/signals/commit/e491448b1e3adcc3a26da7177e5f9dacb9fb161a))
* read error on nil zero values ([8da7a28](https://github.com/gradii/signals/commit/8da7a2838a55207c79479779c589fcf20fe243d0))
* rw race condition ([ac5439d](https://github.com/gradii/signals/commit/ac5439d2fd6366dad3ff72a6c501aba5dc7e1938))
* **signals:** auto-lock debug owner GID on first use and fix Resource Reload & hookScope guards ([6a83156](https://github.com/gradii/signals/commit/6a8315699cbf4d16332260907fed306b62d78724))
* **signals:** harden cycle recovery, scheduler ordering, context isolation, and NaN equality ([f40fe1b](https://github.com/gradii/signals/commit/f40fe1b4c9c51daeda04f7af082306b3c76f41b2))
* **signals:** harden link deduplication, notify recovery, teardown batching, and Resource GC ([29a3eb8](https://github.com/gradii/signals/commit/29a3eb83e7f360c605c51144aeb53b76d7a77c19))
* **signals:** harden panic safety, zero-alloc projections, and error-version semantics ([4878842](https://github.com/gradii/signals/commit/48788424528e3a7d7be03021b2dfd7a5b3302dfe))
* **signals:** resolve same-frame Resource race, scheduler wakeup, and cleanup chaining ([7985390](https://github.com/gradii/signals/commit/7985390425186fb7c1e2d11ea5e45f3955883da1))
* **wasm:** goroutine isolation ([592667e](https://github.com/gradii/signals/commit/592667e4e4460347fe6d7c8fe3e704c9b3b54d19))


### Performance Improvements

* **signals:** compact node layout, lock-free clean reads, and 0-alloc concurrent scopes ([8b421b8](https://github.com/gradii/signals/commit/8b421b8ae94ea04a33545d06026ffe4b1d5f06ac))


### Miscellaneous Chores

* release 0.1.0 ([022f5c7](https://github.com/gradii/signals/commit/022f5c7e0880f458d2a00da4c2181d5801675c54))


### Code Refactoring

* new public api ([1b702a8](https://github.com/gradii/signals/commit/1b702a8dc0c6c6a633d0e06ba7147c341288087e))

## Changelog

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
