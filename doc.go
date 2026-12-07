// Package signals implements a zero-dependency, zero-allocation, single-goroutine
// push-pull reactive signals runtime for Go, modeled directly on Angular Signals.
//
// # Architecture & Execution Model
//
// The reactive graph uses a two-phase push-pull algorithm:
//
//  1. Push phase (dirty notification): Writing a new value to a [Signal] or
//     [LinkedSignal] increments its node version and the global graph epoch,
//     eagerly marking downstream live consumers dirty and scheduling affected
//     watchers without executing user derivations during notification.
//  2. Pull phase (lazy versioned evaluation): Reading a [Computed] or
//     [LinkedSignal] (or flushing a dirty [Effect] / [Watch]) polls upstream
//     producers recursively and recomputes only when an upstream version
//     actually changed, guaranteeing glitch-free diamond consistency.
//
// Non-live [Computed] and [LinkedSignal] nodes do not register reverse
// subscriber links on their upstream dependencies until observed by a live
// [Effect] or [Watch]. Consequently, unreferenced [Computed] and [LinkedSignal]
// values are eligible for standard Go garbage collection without requiring
// explicit teardown, whereas live [Effect], [Watch], and [Resource] instances
// remain active until their Destroy method (or a bound [DestroyRef]) is called.
//
// # Core Primitives
//
//   - [NewSignal]: Writable reactive state ([Signal.Get], [Signal.Set],
//     [Signal.Update], [Signal.AsReadonly]).
//   - [NewComputed]: Strictly read-only, lazily memoized derivation
//     ([Computed.Get]). Panics performed inside a computation are cached and
//     re-panicked until an upstream dependency changes. Signal mutations inside
//     a [Computed] or [LinkedSignal] derivation panic unconditionally, even if
//     wrapped in [Untrack] or [UntrackDo].
//   - [NewLinkedSignal] and [NewLinkedSignalWithPrev]: Writable derived state
//     that automatically resets when upstream dependencies change while
//     supporting manual [LinkedSignal.Set] and [LinkedSignal.Update] overrides
//     in between.
//   - [Effect] and [CreateWatch]: Reactive side-effects and low-level framework
//     watchers with automatic per-run cleanup registration ([CleanupRegisterFn])
//     and collective teardown via [DestroyRef].
//   - [Untrack] and [UntrackDo]: Execute reads without recording dependencies
//     on the currently active reactive consumer.
//   - [Batch], [Flush], and [SetScheduler]: Coalesce multiple writes and
//     integrate effect flushing into external UI, WebAssembly, or game loops.
//
// # Single-Goroutine Ownership & Concurrent I/O
//
// All reactive graph primitives ([Signal], [Computed], [LinkedSignal],
// [Effect], [Watch], [DestroyRef], [Batch], [Flush], [SetScheduler]) belong to
// a single owning goroutine and are intentionally lock-free. Never invoke
// Get, Set, Update, Effect, or Flush directly from another goroutine.
//
// To bridge concurrent background goroutines safely:
//
//   - Background reads: Read plain Go values on the owning goroutine (or via
//     the synchronous params callback of [NewResource] / [NewResourceWithOpt])
//     and pass plain values into background goroutines.
//   - Background writes: Use [NewResource] / [NewResourceWithOpt] for managed
//     async loaders with automatic [context.Context] cancellation, or call
//     [ScheduleAsync] from any goroutine to enqueue a mutation callback into
//     the thread-safe inbox drained by [Flush] on the owning goroutine.
//
// Calling [BindGoroutine] on the owning goroutine enables strict runtime
// ownership verification when compiled with -race or -tags=sigdebug, panicking
// with [*CrossGoroutineError] on any cross-goroutine violation while compiling
// to zero-cost no-ops in standard production builds.
package signals
