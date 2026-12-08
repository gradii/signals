package signals

import (
	"context"
	"fmt"
)

// ResourceStatus represents the reactive lifecycle state of an asynchronous Resource
// (aligned with Angular's ResourceStatus).
type ResourceStatus uint8

const (
	// ResourceIdle indicates the resource has no active params (opted out) or was destroyed.
	ResourceIdle ResourceStatus = iota
	// ResourceLoading indicates a fresh load triggered by new reactive params.
	ResourceLoading
	// ResourceReloading indicates an explicit Reload() for the same params; previous value is retained.
	ResourceReloading
	// ResourceResolved indicates the background loader completed with a valid value.
	ResourceResolved
	// ResourceError indicates params evaluation or the background loader failed with an error.
	ResourceError
	// ResourceLocal indicates the value was manually overridden via Set or Update.
	ResourceLocal
)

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
		return "unknown"
	}
}

// ResourceValueError is panicked by [Resource.Value] and [Resource.Update] when invoked while
// Status() == ResourceError. Use [Resource.Get], [Resource.HasValue], or [Resource.Error] to
// inspect errors without panicking, or [Resource.Set] to overwrite an error state locally.
type ResourceValueError struct {
	Err error
}

func (e *ResourceValueError) Error() string {
	return fmt.Sprintf("signals: Resource is currently in an error state: %v", e.Err)
}

func (e *ResourceValueError) Unwrap() error {
	return e.Err
}

// ResourceRequest carries plain request parameters and previous ResourceStatus into a background loader.
type ResourceRequest[R any] struct {
	Params         R
	PreviousStatus ResourceStatus
}

// ResourceOptions configures optional default value, equality comparison, DestroyRef, and debug name for a Resource.
type ResourceOptions[T any] struct {
	DefaultValue T
	Equal        EqualFn[T]
	DestroyRef   *DestroyRef
	DebugName    string
}

type resourceHandle[T any] interface {
	Value() T
	Get() (T, error)
	Status() ResourceStatus
	IsLoading() bool
	Error() error
	HasValue() bool
	Set(T)
	Update(func(T) T)
	Reload() bool
	Destroy()
	AsReadonly() ReadonlyResource[T]
}

// ReadonlyResource is a zero-allocation read-only value projection of a Resource.
type ReadonlyResource[T any] struct {
	h resourceHandle[T]
}

func (r ReadonlyResource[T]) Value() T               { return r.h.Value() }
func (r ReadonlyResource[T]) Get() (T, error)        { return r.h.Get() }
func (r ReadonlyResource[T]) Status() ResourceStatus { return r.h.Status() }
func (r ReadonlyResource[T]) IsLoading() bool        { return r.h.IsLoading() }
func (r ReadonlyResource[T]) Error() error           { return r.h.Error() }
func (r ReadonlyResource[T]) HasValue() bool         { return r.h.HasValue() }

// Resource bridges synchronous single-goroutine signals on a Runtime with concurrent background goroutines.
// Dependencies are tracked synchronously in params on the Runtime's owning goroutine; loader executes
// concurrently in a background goroutine with automatic context cancellation on param changes,
// manual Set overrides, Reload, or Destroy/DestroyRef teardown, and delivers results back via
// [Runtime.ScheduleAsync] to be applied on the owning goroutine during [Runtime.Flush].
type Resource[T any] struct {
	h resourceHandle[T]
}

// Value returns the current value (tracking the dependency), or panics with *ResourceValueError
// if the resource is currently in ResourceError state.
func (r *Resource[T]) Value() T { return r.h.Value() }

// Get returns the current (value, error) pair reactively without panicking on ResourceError.
func (r *Resource[T]) Get() (T, error) { return r.h.Get() }

// Status returns the current ResourceStatus, tracking the dependency.
func (r *Resource[T]) Status() ResourceStatus { return r.h.Status() }

// IsLoading reports whether Status is ResourceLoading or ResourceReloading, tracking the dependency.
func (r *Resource[T]) IsLoading() bool { return r.h.IsLoading() }

// Error returns the current error when in ResourceError state (or nil otherwise), tracking the dependency.
func (r *Resource[T]) Error() error { return r.h.Error() }

// HasValue reports whether the resource currently holds a valid resolved or local value.
func (r *Resource[T]) HasValue() bool { return r.h.HasValue() }

// Set cancels any in-flight load and overrides the resource locally (Status becomes ResourceLocal).
func (r *Resource[T]) Set(value T) { r.h.Set(value) }

// Update reads the current value untracked, applies updater, and sets the local override.
// Panics with *ResourceValueError if the resource is currently in ResourceError state.
func (r *Resource[T]) Update(updater func(current T) T) { r.h.Update(updater) }

// Reload re-runs the background loader for the current params while retaining the previous value
// in ResourceReloading status. Returns false if destroyed, opted out without active params, in
// ResourceError due to a params panic, or currently Idle, Loading, or already Reloading.
func (r *Resource[T]) Reload() bool { return r.h.Reload() }

// Destroy cancels any in-flight load, tears down internal reactive watchers, and transitions to ResourceIdle.
func (r *Resource[T]) Destroy() { r.h.Destroy() }

// AsReadonly returns a zero-allocation read-only projection of this Resource.
func (r *Resource[T]) AsReadonly() ReadonlyResource[T] {
	return r.h.AsReadonly()
}

// NewResource creates a Resource bound to rt from reactive params and a background loader goroutine.
// If params is nil, loader runs once initially and thereafter only when Reload() is called.
func (rt *Runtime) NewResource[R, T any](
	params func() R,
	loader func(ctx context.Context, params R) (T, error),
	options ...ResourceOptions[T],
) *Resource[T] {
	rt.mustNotBeNil()
	if loader == nil {
		panic("signals: NewResource loader cannot be nil")
	}
	var optParams func() (R, bool)
	if params != nil {
		optParams = func() (R, bool) {
			return params(), true
		}
	}
	return rt.NewResourceWithOpt(
		optParams,
		func(ctx context.Context, req ResourceRequest[R]) (T, error) {
			return loader(ctx, req.Params)
		},
		options...,
	)
}

// NewResourceWithOpt creates a Resource bound to rt whose params function can return (zero, false) to opt out
// of loading and stay in ResourceIdle state, and whose loader receives ResourceRequest[R] (including PreviousStatus).
func (rt *Runtime) NewResourceWithOpt[R, T any](
	params func() (R, bool),
	loader func(ctx context.Context, req ResourceRequest[R]) (T, error),
	options ...ResourceOptions[T],
) *Resource[T] {
	rt.mustNotBeNil()
	if loader == nil {
		panic("signals: NewResourceWithOpt loader cannot be nil")
	}
	var opts ResourceOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.DestroyRef != nil && opts.DestroyRef.rt != rt {
		panic("signals: DestroyRef belongs to a different Runtime")
	}
	rt.enterGoroutine("Runtime.NewResource", opts.DebugName)
	defer rt.leaveGoroutine()

	rt.assertWritesAllowed()

	if params == nil {
		params = func() (R, bool) {
			var zero R
			return zero, true
		}
	}
	impl := newResourceImpl(rt, params, loader, opts)
	return &Resource[T]{h: impl}
}

type paramPair[R any] struct {
	val R
	ok  bool
}

type wrappedReq[R any] struct {
	params    R
	hasParams bool
	reloadSeq uint64
	paramErr  error
}

type resourceState[R, T any] struct {
	req            wrappedReq[R]
	reqID          uint64
	status         ResourceStatus
	previousStatus ResourceStatus
	value          T
	hasVal         bool
	err            error
}

type resourceImpl[R, T any] struct {
	rt            *Runtime
	defaultValue  T
	equal         EqualFn[T]
	comparableVal bool
	debugName     string
	paramsFn      func() (R, bool)
	loader        func(ctx context.Context, req ResourceRequest[R]) (T, error)

	destroyed   bool
	nextReqSeq  uint64
	activeReqID uint64
	cancelLoad  context.CancelFunc

	paramsComp    *Computed[paramPair[R]]
	extReq        *LinkedSignal[wrappedReq[R]]
	state         *LinkedSignal[resourceState[R, T]]
	effectRef     *EffectRef
	valueComp     *Computed[T]
	statusComp    *Computed[ResourceStatus]
	errComp       *Computed[error]
	isLoadingComp *Computed[bool]
	hasValueComp  *Computed[bool]
}

func wrapPanicAsError(rec any) error {
	if err, ok := rec.(error); ok {
		return err
	}
	return fmt.Errorf("%v", rec)
}

func newResourceImpl[R, T any](
	rt *Runtime,
	params func() (R, bool),
	loader func(ctx context.Context, req ResourceRequest[R]) (T, error),
	opts ResourceOptions[T],
) *resourceImpl[R, T] {
	res := &resourceImpl[R, T]{
		rt:            rt,
		defaultValue:  opts.DefaultValue,
		equal:         opts.Equal,
		comparableVal: opts.Equal == nil && isStrictlyComparableType[T](),
		debugName:     opts.DebugName,
		paramsFn:      params,
		loader:        loader,
	}

	res.paramsComp = rt.NewComputed(func() paramPair[R] {
		if res.destroyed || res.paramsFn == nil {
			return paramPair[R]{}
		}
		val, ok := res.paramsFn()
		return paramPair[R]{val: val, ok: ok}
	})

	alwaysChangedReq := func(_, _ wrappedReq[R]) bool { return false }
	alwaysChangedState := func(_, _ resourceState[R, T]) bool { return false }

	res.extReq = rt.NewLinkedSignal(func() (out wrappedReq[R]) {
		if res.destroyed || res.paramsComp == nil {
			return wrappedReq[R]{}
		}
		defer func() {
			if rec := recover(); rec != nil {
				if _, isCross := rec.(*CrossGoroutineError); isCross {
					panic(rec)
				}
				out = wrappedReq[R]{
					hasParams: false,
					paramErr:  wrapPanicAsError(rec),
				}
			}
		}()
		pair := res.paramsComp.Get()
		return wrappedReq[R]{
			params:    pair.val,
			hasParams: pair.ok,
		}
	}, LinkedSignalOptions[wrappedReq[R]]{
		Equal: alwaysChangedReq,
	})

	res.state = rt.NewLinkedSignalWithPrev(
		res.extReq.Get,
		func(req wrappedReq[R], prev *LinkedPrevious[wrappedReq[R], resourceState[R, T]]) resourceState[R, T] {
			res.nextReqSeq++
			reqID := res.nextReqSeq
			prevStatus := ResourceIdle
			if prev != nil {
				prevStatus = prev.Value.status
			}

			if req.paramErr != nil {
				return resourceState[R, T]{
					req:            req,
					reqID:          reqID,
					status:         ResourceError,
					previousStatus: prevStatus,
					value:          res.defaultValue,
					hasVal:         false,
					err:            req.paramErr,
				}
			}

			if !req.hasParams {
				return resourceState[R, T]{
					req:            req,
					reqID:          reqID,
					status:         ResourceIdle,
					previousStatus: prevStatus,
					value:          res.defaultValue,
					hasVal:         false,
				}
			}

			if req.reloadSeq > 0 && prev != nil {
				keepVal := res.defaultValue
				keepHasVal := false
				if prev.Value.status != ResourceError && prev.Value.hasVal {
					keepVal = prev.Value.value
					keepHasVal = true
				}
				return resourceState[R, T]{
					req:            req,
					reqID:          reqID,
					status:         ResourceReloading,
					previousStatus: prevStatus,
					value:          keepVal,
					hasVal:         keepHasVal,
				}
			}

			return resourceState[R, T]{
				req:            req,
				reqID:          reqID,
				status:         ResourceLoading,
				previousStatus: prevStatus,
				value:          res.defaultValue,
				hasVal:         false,
			}
		},
		LinkedSignalOptions[resourceState[R, T]]{
			Equal: alwaysChangedState,
		},
	)

	if opts.DestroyRef != nil && opts.DestroyRef.destroyed {
		res.Destroy()
		return res
	}

	returned := false
	defer func() {
		if !returned {
			res.destroyed = true
			res.abortInProgress()
			res.loader = nil
			res.paramsFn = nil
			if res.effectRef != nil {
				res.effectRef.Destroy()
				res.effectRef = nil
			}
			if res.paramsComp != nil {
				consumerDestroy(&res.paramsComp.consumerNode)
				res.paramsComp.value = paramPair[R]{}
				res.paramsComp.err = nil
				res.paramsComp.computation = nil
				res.paramsComp = nil
			}
		}
	}()

	res.effectRef = rt.Effect(res.runLoadEffect)

	if opts.DestroyRef != nil {
		opts.DestroyRef.OnDestroy(res.Destroy)
	}

	returned = true
	return res
}

func (r *resourceImpl[R, T]) AsReadonly() ReadonlyResource[T] {
	r.rt.checkGoroutine("Resource.AsReadonly", r.debugName)
	return ReadonlyResource[T]{h: r}
}

func (r *resourceImpl[R, T]) scrubStaleProjections(st resourceState[R, T]) {
	rt := r.rt
	if r.valueComp != nil && (!st.hasVal || (st.status != ResourceError && r.valueComp.state == stateErrored)) {
		func() {
			defer func() { _ = recover() }()
			_ = rt.Untrack(r.valueComp.Get)
		}()
	}
	if st.status != ResourceError && r.errComp != nil {
		_ = rt.Untrack(r.errComp.Get)
	}
}

func (r *resourceImpl[R, T]) abortInProgress() {
	if r.cancelLoad != nil {
		r.cancelLoad()
		r.cancelLoad = nil
	}
	r.activeReqID = 0
}

func (r *resourceImpl[R, T]) runLoadEffect() {
	rt := r.rt
	// Track ONLY extReq so delivering state updates never re-triggers runLoadEffect.
	_ = r.extReq.Get()
	st := rt.Untrack(r.state.Get)

	r.abortInProgress()
	r.scrubStaleProjections(st)

	if r.destroyed || !st.req.hasParams || st.req.paramErr != nil {
		return
	}
	if st.status != ResourceLoading && st.status != ResourceReloading {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	reqID := st.reqID
	r.cancelLoad = cancel
	r.activeReqID = reqID

	loader := r.loader
	reqArg := ResourceRequest[R]{
		Params:         st.req.params,
		PreviousStatus: st.previousStatus,
	}
	reqSnap := st.req

	go func() {
		var val T
		var err error
		var fatalCrossErr *CrossGoroutineError

		func() {
			enterResourceLoaderDebug()
			defer leaveResourceLoaderDebug()
			defer func() {
				if rec := recover(); rec != nil {
					if cross, ok := rec.(*CrossGoroutineError); ok {
						fatalCrossErr = cross
						return
					}
					err = wrapPanicAsError(rec)
				}
			}()
			val, err = loader(ctx, reqArg)
		}()

		rt.ScheduleAsync(func() {
			if fatalCrossErr != nil {
				if r.activeReqID == reqID {
					r.abortInProgress()
				}
				panic(fatalCrossErr)
			}
			if r.destroyed || ctx.Err() != nil || r.activeReqID != reqID {
				return
			}
			// Pull r.state untracked first so any same-frame upstream params change queued
			// before Flush() advances st.reqID and discards this stale completion cleanly.
			if st := rt.Untrack(r.state.Get); st.reqID != reqID {
				return
			}
			r.abortInProgress()
			if err != nil {
				rt.Batch(func() {
					errState := resourceState[R, T]{
						req:            reqSnap,
						reqID:          reqID,
						status:         ResourceError,
						previousStatus: ResourceError,
						value:          r.defaultValue,
						hasVal:         false,
						err:            err,
					}
					r.state.Set(errState)
					r.scrubStaleProjections(errState)
				})
				return
			}
			rt.Batch(func() {
				okState := resourceState[R, T]{
					req:            reqSnap,
					reqID:          reqID,
					status:         ResourceResolved,
					previousStatus: ResourceResolved,
					value:          val,
					hasVal:         true,
				}
				r.state.Set(okState)
				r.scrubStaleProjections(okState)
			})
		})
	}()
}

func (r *resourceImpl[R, T]) Value() T {
	rt := r.rt
	rt.checkGoroutine("Resource.Value", r.debugName)
	if r.valueComp == nil {
		r.valueComp = rt.NewComputed(func() T {
			st := r.state.Get()
			if st.status == ResourceError {
				panic(&ResourceValueError{Err: st.err})
			}
			if !st.hasVal {
				return r.defaultValue
			}
			return st.value
		}, SignalOptions[T]{
			Equal:     r.equal,
			DebugName: r.debugName,
		})
	}
	return r.valueComp.Get()
}

func (r *resourceImpl[R, T]) Get() (T, error) {
	r.rt.checkGoroutine("Resource.Get", r.debugName)
	if err := r.Error(); err != nil {
		return r.defaultValue, err
	}
	return r.Value(), nil
}

func (r *resourceImpl[R, T]) Status() ResourceStatus {
	rt := r.rt
	rt.checkGoroutine("Resource.Status", r.debugName)
	if r.statusComp == nil {
		r.statusComp = rt.NewComputed(func() ResourceStatus {
			return r.state.Get().status
		})
	}
	return r.statusComp.Get()
}

func (r *resourceImpl[R, T]) IsLoading() bool {
	rt := r.rt
	rt.checkGoroutine("Resource.IsLoading", r.debugName)
	if r.isLoadingComp == nil {
		r.isLoadingComp = rt.NewComputed(func() bool {
			s := r.state.Get().status
			return s == ResourceLoading || s == ResourceReloading
		})
	}
	return r.isLoadingComp.Get()
}

func (r *resourceImpl[R, T]) Error() error {
	rt := r.rt
	rt.checkGoroutine("Resource.Error", r.debugName)
	if r.errComp == nil {
		r.errComp = rt.NewComputed(func() error {
			st := r.state.Get()
			if st.status == ResourceError {
				return st.err
			}
			return nil
		})
	}
	return r.errComp.Get()
}

func (r *resourceImpl[R, T]) HasValue() bool {
	rt := r.rt
	rt.checkGoroutine("Resource.HasValue", r.debugName)
	if r.hasValueComp == nil {
		r.hasValueComp = rt.NewComputed(func() bool {
			st := r.state.Get()
			if st.status == ResourceError {
				return false
			}
			return st.hasVal
		})
	}
	return r.hasValueComp.Get()
}

func (r *resourceImpl[R, T]) Set(value T) {
	rt := r.rt
	rt.enterGoroutine("Resource.Set", r.debugName)
	defer rt.leaveGoroutine()

	rt.assertWritesAllowed()

	if r.destroyed {
		return
	}
	st := rt.Untrack(r.state.Get)
	if st.status == ResourceLocal && st.hasVal {
		isEq := false
		if r.equal != nil {
			isEq = func() bool {
				prevConsumer, prevWatch := rt.pauseReactiveContext()
				defer rt.resumeReactiveContext(prevConsumer, prevWatch)
				return r.equal(st.value, value)
			}()
		} else if r.comparableVal {
			isEq = comparableEqual(st.value, value)
		} else {
			isEq = defaultFallbackEqual(st.value, value)
		}
		if isEq {
			return
		}
	}

	r.abortInProgress()
	r.nextReqSeq++
	rt.Batch(func() {
		localState := resourceState[R, T]{
			req:            st.req,
			reqID:          r.nextReqSeq,
			status:         ResourceLocal,
			previousStatus: ResourceLocal,
			value:          value,
			hasVal:         true,
		}
		r.state.Set(localState)
		r.scrubStaleProjections(localState)
	})
}

func (r *resourceImpl[R, T]) Update(updater func(current T) T) {
	if updater == nil {
		panic("signals: Resource.Update updater cannot be nil")
	}
	rt := r.rt
	rt.enterGoroutine("Resource.Update", r.debugName)
	defer rt.leaveGoroutine()

	rt.assertWritesAllowed()

	if r.destroyed {
		return
	}
	st := rt.Untrack(r.state.Get)
	if st.status == ResourceError {
		panic(&ResourceValueError{Err: st.err})
	}
	curr := r.defaultValue
	if st.hasVal {
		curr = st.value
	}
	r.Set(updater(curr))
}

func (r *resourceImpl[R, T]) Reload() bool {
	rt := r.rt
	rt.enterGoroutine("Resource.Reload", r.debugName)
	defer rt.leaveGoroutine()

	rt.assertWritesAllowed()

	if r.destroyed {
		return false
	}
	st := rt.Untrack(r.state.Get)
	if !st.req.hasParams || st.req.paramErr != nil || st.status == ResourceIdle || st.status == ResourceLoading || st.status == ResourceReloading {
		return false
	}
	r.extReq.Update(func(prev wrappedReq[R]) wrappedReq[R] {
		prev.reloadSeq++
		return prev
	})
	return true
}

func (r *resourceImpl[R, T]) Destroy() {
	rt := r.rt
	rt.enterGoroutine("Resource.Destroy", r.debugName)
	defer rt.leaveGoroutine()

	if rt.inNotificationPhase {
		panic("signals: cannot call Resource.Destroy during notification phase")
	}
	if rt.inComputedDepth > 0 {
		panic("signals: cannot call Resource.Destroy within a computed derivation")
	}

	if r.destroyed {
		return
	}

	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)

	r.destroyed = true
	r.abortInProgress()
	r.loader = nil
	r.paramsFn = nil
	if r.effectRef != nil {
		r.effectRef.Destroy()
		r.effectRef = nil
	}
	if r.paramsComp != nil {
		consumerDestroy(&r.paramsComp.consumerNode)
		r.paramsComp.value = paramPair[R]{}
		r.paramsComp.err = nil
		r.paramsComp.computation = nil
		r.paramsComp = nil
	}

	// Reset extReq to an empty opt-out request and pull state + lazy projections inside a Batch so all
	// internal caches are cleared before any synchronous downstream Effect flush runs.
	rt.Batch(func() {
		r.extReq.Set(wrappedReq[R]{})
		idleState := rt.Untrack(r.state.Get)
		r.scrubStaleProjections(idleState)
	})
}
