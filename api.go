//go:build !race && !sigdebug

package signals

import "fmt"

// EqualFn compares two signal values and reports whether they should be treated as equal
// (aligned with Angular's ValueEqualityFn<T> in reactivity/api.ts).
type EqualFn[T any] func(a, b T) bool

// ReadonlySignal is a read-only reactive view returned by Signal.AsReadonly, Computed, or LinkedSignal.AsReadonly
// (aligned with Angular's Signal<T> in reactivity/api.ts).
type ReadonlySignal[T any] struct {
	src readonlySource[T]
}

type readonlySource[T any] interface {
	Get() T
	String() string
}

// Get reads the current value and records a dependency on the signal's Runtime active consumer.
func (r ReadonlySignal[T]) Get() T {
	return r.src.Get()
}

// String formats the current value without recording a reactive dependency.
func (r ReadonlySignal[T]) String() string {
	if r.src == nil {
		return "[ReadonlySignal: <nil>]"
	}
	return r.src.String()
}

// RuntimeOptions configures optional initialization settings for a [Runtime].
type RuntimeOptions struct {
	// Scheduler, if non-nil, installs an initial custom frame/event-loop flush scheduler
	// (equivalent to calling rt.SetScheduler(opts.Scheduler) upon creation).
	//
	// Concurrency contract: when [Runtime.ScheduleAsync] or [Runtime.NewResource] is used,
	// Scheduler may be invoked from arbitrary background goroutines and therefore must be
	// goroutine-safe (for example, performing a non-blocking send on a buffered channel)
	// and must not invoke flush() synchronously on a non-owning goroutine.
	Scheduler func(flush func())

	// OwnerCheck customizes goroutine/thread ownership verification in debug and race
	// builds (-tags=sigdebug or -race) and is completely ignored (zero memory and zero
	// CPU overhead) in production builds:
	//
	//   - nil (default): permanently locks the first goroutine that invokes any reactive
	//     operation on the Runtime as its sole legal owner.
	//   - [SerialGoroutines]: disables permanent single-goroutine ID pinning so different
	//     goroutines may take turns serially (e.g., CGo main-thread callbacks such as
	//     Godot/graphics.gd, Cocoa, or GTK, Go iter.Pull coroutines, or serial actor pools),
	//     while still catching concurrent overlapping calls and Resource loader violations.
	//   - custom predicate (e.g., an OS main-thread check returning true on the engine's
	//     main thread): enables serial goroutine rotation and panics with [*CrossGoroutineError]
	//     whenever OwnerCheck returns false, even when the Runtime is idle between frames.
	OwnerCheck func() bool
}

// SerialGoroutines is a built-in [RuntimeOptions.OwnerCheck] policy that allows different
// goroutines to operate on a [Runtime] serially (one at a time without concurrent overlap),
// suitable for CGo callback engines (such as Godot/graphics.gd or native GUI toolkits),
// Go iter.Pull coroutines, and serial actor handoffs.
func SerialGoroutines() bool { return true }

// SignalOptions configures optional custom equality and debug naming for Signal and Computed
// (aligned with Angular's CreateSignalOptions<T> / CreateComputedOptions<T>).
type SignalOptions[T any] struct {
	Equal     EqualFn[T]
	DebugName string
}

// LinkedPrevious holds the previous evaluated source value and derived/manual value passed to
// NewLinkedSignalWithPrev's computation function on subsequent upstream resets
// (aligned with Angular's PreviousValue<S, D> in linked_signal.ts).
type LinkedPrevious[S, D any] struct {
	Source S
	Value  D
}

// LinkedSignalOptions configures optional equality, debug name, and custom Set write interceptor
// for LinkedSignal.
type LinkedSignalOptions[D any] struct {
	Equal     EqualFn[D]
	DebugName string
	Set       func(newValue D, rawSet func(D))
}

// EffectOptions configures optional DestroyRef lifecycle binding and debug name for Effect
// (aligned with Angular's CreateEffectOptions).
type EffectOptions struct {
	DestroyRef *DestroyRef
	DebugName  string
}

// ResourceStatus represents the lifecycle state of an asynchronous Resource
// (aligned with Angular's ResourceStatus in resource/api.ts).
type ResourceStatus uint8

const (
	ResourceIdle ResourceStatus = iota
	ResourceLoading
	ResourceReloading
	ResourceResolved
	ResourceError
	ResourceLocal
)

// String returns the human-readable name of the ResourceStatus.
func (s ResourceStatus) String() string {
	switch s {
	case ResourceIdle:
		return "idle"
	case ResourceLoading:
		return "loading"
	case ResourceReloading:
		return "reloading"
	case ResourceResolved:
		return "resolved"
	case ResourceError:
		return "error"
	case ResourceLocal:
		return "local"
	default:
		return fmt.Sprintf("ResourceStatus(%d)", uint8(s))
	}
}

// ResourceRequest carries the evaluated request parameters and previous ResourceStatus
// into a NewResourceWithOpt background loader.
type ResourceRequest[R any] struct {
	Params         R
	PreviousStatus ResourceStatus
}

// ResourceOptions configures optional default fallback value, custom equality, DestroyRef binding,
// and debug name for NewResource and NewResourceWithOpt.
type ResourceOptions[T any] struct {
	DefaultValue T
	Equal        EqualFn[T]
	DestroyRef   *DestroyRef
	DebugName    string
}

// ReadonlyResource exposes only the reactive read projections of a Resource
// (aligned with Angular's Resource<T> readonly interface in resource/api.ts).
type ReadonlyResource[T any] struct {
	h resourceReadHandle[T]
}

type resourceReadHandle[T any] interface {
	Value() T
	Get() (T, error)
	Status() ResourceStatus
	IsLoading() bool
	Error() error
	HasValue() bool
}

// Value returns the current value (or DefaultValue while loading/idle), panicking with *ResourceValueError in ResourceError.
func (r ReadonlyResource[T]) Value() T { return r.h.Value() }

// Get returns (value, nil) or (DefaultValue, err) in ResourceError without panicking, tracking both Error() and Value().
func (r ReadonlyResource[T]) Get() (T, error) { return r.h.Get() }

// Status returns and tracks the current ResourceStatus.
func (r ReadonlyResource[T]) Status() ResourceStatus { return r.h.Status() }

// IsLoading reports and tracks whether Status is ResourceLoading or ResourceReloading.
func (r ReadonlyResource[T]) IsLoading() bool { return r.h.IsLoading() }

// Error returns and tracks the current error when in ResourceError, or nil otherwise.
func (r ReadonlyResource[T]) Error() error { return r.h.Error() }

// HasValue reports and tracks whether a valid Resolved or Local value is currently held.
func (r ReadonlyResource[T]) HasValue() bool { return r.h.HasValue() }
