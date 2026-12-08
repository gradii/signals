// Package signals implements a zero-dependency, zero-allocation, per-Runtime
// single-goroutine push-pull reactive signals engine for Go 1.27+, modeled
// directly on Angular Signals.
//
// # Isolated Single-Goroutine Runtime
//
// All reactive state, dependency tracking, effect queues, and async delivery
// inboxes live inside an explicit [Runtime] created via [NewRuntime] (there is
// no package-level mutable global state). Multiple independent [Runtime]
// instances may execute concurrently on separate goroutines with zero shared
// state or lock contention, while each individual [Runtime] belongs strictly to
// a single owning goroutine.
//
// # Architecture & Execution Model
//
// Within a [Runtime], the reactive graph uses a two-phase push-pull algorithm:
//
//  1. Push phase (dirty notification): Writing a new value to a [Signal] or
//     [LinkedSignal] increments its node version and the Runtime's graph epoch,
//     eagerly marking downstream live consumers dirty and scheduling affected
//     watchers without executing user derivations during notification.
//  2. Pull phase (lazy versioned evaluation): Reading a [Computed] or
//     [LinkedSignal] (or flushing a dirty [EffectRef] / [Watch]) polls upstream
//     producers recursively and recomputes only when an upstream version
//     actually changed, guaranteeing glitch-free diamond consistency.
//
// Non-live [Computed] and [LinkedSignal] nodes do not register reverse
// subscriber links on their upstream dependencies until observed by a live
// [Runtime.Effect] or [Runtime.CreateWatch]. Consequently, unreferenced
// [Computed] and [LinkedSignal] values are eligible for standard Go garbage
// collection without requiring explicit teardown, whereas live [EffectRef],
// [Watch], and [Resource] instances remain active until their Destroy method
// (or a bound [DestroyRef]) is called.
//
// # Core Primitives (Methods on *Runtime)
//
//   - [NewRuntime]: Creates an isolated single-goroutine reactive [Runtime].
//   - [Runtime.NewSignal]: Writable reactive state ([Signal.Get], [Signal.Set],
//     [Signal.Update], [Signal.AsReadonly]).
//   - [Runtime.NewComputed]: Strictly read-only, lazily memoized derivation
//     ([Computed.Get]). Panics performed inside a computation are cached and
//     re-panicked until an upstream dependency changes. Direct signal mutations
//     inside a [Computed] or [LinkedSignal] derivation panic unconditionally
//     (and mutations or lifecycle calls wrapped in [Runtime.Untrack] /
//     [Runtime.UntrackDo] panic under -tags=sigdebug or -race).
//   - [Runtime.NewLinkedSignal] and [Runtime.NewLinkedSignalWithPrev]: Writable
//     derived state that automatically resets when upstream dependencies change
//     while supporting manual [LinkedSignal.Set] and [LinkedSignal.Update]
//     overrides in between.
//   - [Runtime.Effect], [Runtime.CreateWatch], and [Runtime.OnCleanup]: Reactive
//     side-effects and low-level framework watchers with per-run cleanup
//     registration via [Runtime.OnCleanup] and collective teardown via
//     [Runtime.NewDestroyRef] / [DestroyRef].
//   - [Runtime.Untrack] and [Runtime.UntrackDo]: Execute reads without recording
//     dependencies on the Runtime's active reactive consumer.
//   - [Runtime.Batch], [Runtime.Flush], and [Runtime.SetScheduler]: Coalesce
//     multiple writes and integrate effect flushing into external UI,
//     WebAssembly, or game loops.
//
// # Single-Goroutine Ownership & Concurrent I/O
//
// Every individual [Runtime] and all primitives created from it belong to one
// owning goroutine and are intentionally lock-free. Never invoke Get, Set,
// Update, Effect, or Flush on a Runtime's primitives directly from another
// goroutine.
//
// To bridge concurrent background goroutines back to a specific [Runtime]:
//
//   - Background reads: Read plain Go values on the Runtime's owning goroutine
//     (or via the synchronous params callback of [Runtime.NewResource] /
//     [Runtime.NewResourceWithOpt]) and pass plain values into background
//     goroutines.
//   - Background writes: Use [Runtime.NewResource] / [Runtime.NewResourceWithOpt]
//     for managed async loaders with automatic [context.Context] cancellation,
//     or call [Runtime.ScheduleAsync] from any goroutine to enqueue a mutation
//     callback into that Runtime's thread-safe inbox drained by [Runtime.Flush]
//     on the owning goroutine.
//
// # Debug Mode for Development, Testing & AI Assistants (-tags=sigdebug / -race)
//
// This package compiles two physically separate module implementations:
//
//   - Default production build (!race && !sigdebug): 1:1 Angular-aligned
//     zero-guard implementation with zero nil/contract/goroutine check overhead
//     for maximum Go AST inlining and 0 allocs/op performance.
//   - Debug / Race build (-tags=sigdebug or -race): Full-defense replacement
//     modules (*_debug.go) that immediately catch cross-goroutine access,
//     Resource loader signal access, zero-value reactive structs, nil callbacks,
//     cross-Runtime DestroyRef mixing, Computed+Untrack writes or side-effects,
//     Resource params side-effects, read-only EqualFn/String() mutations,
//     escaped LinkedSignal rawSet calls, and notification-phase violations.
//
// Downstream consumers and AI coding assistants should ALWAYS run tests and
// debugging sessions with -tags=sigdebug or -race:
//
//	go test -tags=sigdebug ./...
//	go test -race ./...
//	GOOS=js GOARCH=wasm go test -tags=sigdebug ./...
//
// In -tags=sigdebug or -race builds, the first goroutine to invoke any reactive
// operation on a [Runtime] is automatically and permanently locked in as its
// sole legal owner via atomic CAS (panicking with [*CrossGoroutineError] on any
// cross-goroutine violation, with zero boilerplate calls required). For CGo
// callback engines (such as Godot/graphics.gd or native GUI toolkits), Go
// iter.Pull coroutines, or serial actor pools where execution rotates serially
// across distinct goroutine IDs, set [RuntimeOptions.OwnerCheck] to
// [SerialGoroutines] or a custom OS main-thread predicate. See llms.txt in the
// module root for a compact AI coding assistant reference.
package signals
