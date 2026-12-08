//go:build race || sigdebug

package signals

import "context"

// Full-defense debug/race replacement for resource.go:
// - Guards nil Runtime, nil loader/updater callbacks, cross-Runtime DestroyRef, and nil/zero-value *Resource[T];
// - Tracks inResourceParamsDepth across params() evaluation, fatally re-panicking any contract violation
//   (nested NewResource, Effect, CreateWatch, Flush, SetScheduler, Destroy, OnCleanup, or signal writes even inside Untrack)
//   aligned with Angular's isInParamsFunction() + rethrowFatalErrors();
// - Tracks activeLoaderGIDs on background loader goroutines to catch any reactive access inside loader;
// - Wraps ResourceOptions.Equal in a read-only EqualFn hook scope.

type Resource[T any] struct {
	h resourceHandle[T]
}

type resourceHandle[T any] interface {
	resourceReadHandle[T]
	Set(value T)
	Update(updater func(current T) T)
	Reload() bool
	Destroy()
	checkOwner(op string)
}

func (r *Resource[T]) mustInit() {
	if r == nil || r.h == nil {
		panicContract("signals: cannot use nil or zero-value Resource; construct via Runtime.NewResource")
	}
}

func (rt *Runtime) NewResource[R, T any](
	params func() R,
	loader func(ctx context.Context, params R) (T, error),
	options ...ResourceOptions[T],
) *Resource[T] {
	rt.mustNotBeNil()
	if loader == nil {
		panicContract("signals: NewResource loader cannot be nil")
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

func (rt *Runtime) NewResourceWithOpt[R, T any](
	params func() (R, bool),
	loader func(ctx context.Context, req ResourceRequest[R]) (T, error),
	options ...ResourceOptions[T],
) *Resource[T] {
	rt.mustNotBeNil()
	if loader == nil {
		panicContract("signals: NewResourceWithOpt loader cannot be nil")
	}
	var opts ResourceOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.DestroyRef != nil {
		opts.DestroyRef.mustInit()
		if opts.DestroyRef.rt != rt {
			panicContract("signals: DestroyRef belongs to a different Runtime")
		}
	}
	rt.enterGoroutine("Runtime.NewResource", opts.DebugName)
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"NewResource",
		"signals: cannot create Resource inside Resource params",
		"signals: cannot create Resource within a computed derivation",
	)
	rt.assertWritesAllowed()

	impl := newResourceImpl(rt, params, loader, opts)
	return &Resource[T]{h: impl}
}

func (r *Resource[T]) Value() T               { r.mustInit(); return r.h.Value() }
func (r *Resource[T]) Get() (T, error)        { r.mustInit(); return r.h.Get() }
func (r *Resource[T]) Status() ResourceStatus { r.mustInit(); return r.h.Status() }
func (r *Resource[T]) IsLoading() bool        { r.mustInit(); return r.h.IsLoading() }
func (r *Resource[T]) Error() error           { r.mustInit(); return r.h.Error() }
func (r *Resource[T]) HasValue() bool         { r.mustInit(); return r.h.HasValue() }
func (r *Resource[T]) Set(value T)            { r.mustInit(); r.h.Set(value) }
func (r *Resource[T]) Update(updater func(current T) T) {
	r.mustInit()
	if updater == nil {
		panicContract("signals: Resource.Update updater cannot be nil")
	}
	r.h.Update(updater)
}
func (r *Resource[T]) Reload() bool { r.mustInit(); return r.h.Reload() }
func (r *Resource[T]) AsReadonly() ReadonlyResource[T] {
	r.mustInit()
	r.h.checkOwner("Resource.AsReadonly")
	return ReadonlyResource[T]{h: r.h}
}
func (r *Resource[T]) Destroy() { r.mustInit(); r.h.Destroy() }

type wrappedReq[R any] struct {
	params    R
	hasParams bool
	reloadSeq uint64
	resetSeq  uint64
	paramErr  error
}

type resourceState[R, T any] struct {
	req            wrappedReq[R]
	reqID          uint64
	valVer         uint64
	errVer         uint64
	status         ResourceStatus
	previousStatus ResourceStatus
	value          T
	hasVal         bool
	err            error
}

type resourceImpl[R, T any] struct {
	rt           *Runtime
	defaultValue T
	equal        EqualFn[T]
	valFlags     nodeFlags
	debugName    string

	paramsFn func() (R, bool)
	loader   func(ctx context.Context, req ResourceRequest[R]) (T, error)

	destroyed    bool
	nextReqSeq   uint64
	resetCounter uint64
	valVerSeq    uint64
	errVerSeq    uint64
	activeReqID  uint64
	cancelLoad   context.CancelFunc

	extReq        *linkedSignalNode[wrappedReq[R], wrappedReq[R]]
	state         *linkedSignalNode[wrappedReq[R], resourceState[R, T]]
	effectRef     *EffectRef
	valueVerComp  *Computed[uint64]
	errVerComp    *Computed[uint64]
	statusComp    *Computed[ResourceStatus]
	isLoadingComp *Computed[bool]
	hasValueComp  *Computed[bool]
}

func debugSubName(base, sub string) string {
	if base == "" {
		return "Resource." + sub
	}
	return "Resource#" + base + "." + sub
}

func newResourceImpl[R, T any](
	rt *Runtime,
	params func() (R, bool),
	loader func(ctx context.Context, req ResourceRequest[R]) (T, error),
	opts ResourceOptions[T],
) *resourceImpl[R, T] {
	if params == nil {
		params = func() (R, bool) {
			var zero R
			return zero, true
		}
	}

	var valFlags nodeFlags
	if opts.Equal == nil {
		valFlags = typeComparabilityFlags[T]()
	}
	paramFlags := typeComparabilityFlags[R]()

	res := &resourceImpl[R, T]{
		rt:           rt,
		defaultValue: opts.DefaultValue,
		equal:        opts.Equal,
		valFlags:     valFlags,
		debugName:    opts.DebugName,
		paramsFn:     params,
		loader:       loader,
	}

	paramsEqual := func(a, b wrappedReq[R]) bool {
		if a.paramErr != nil || b.paramErr != nil {
			return false
		}
		if a.hasParams != b.hasParams {
			return false
		}
		if !a.hasParams {
			return true
		}
		if paramFlags&flagComparable != 0 {
			return comparableEqualWithFlag(paramFlags&flagFloat != 0, a.params, b.params)
		}
		return defaultFallbackEqual(a.params, b.params)
	}

	reqEqual := func(a, b wrappedReq[R]) bool {
		if a.reloadSeq != b.reloadSeq || a.resetSeq != b.resetSeq {
			return false
		}
		return paramsEqual(a, b)
	}

	res.extReq = newLinkedSignalNode[wrappedReq[R], wrappedReq[R]](
		rt,
		func() (out wrappedReq[R]) {
			if res.destroyed || res.paramsFn == nil {
				return wrappedReq[R]{}
			}
			activeFatalCatchers.Add(1)
			paramGID := currentGID()
			defer func() {
				activeFatalCatchers.Add(-1)
				if rec := recover(); rec != nil {
					if consumeDebugFatal(rec, paramGID) {
						panic(rec)
					}
					res.resetCounter++
					out = wrappedReq[R]{
						resetSeq: res.resetCounter,
						paramErr: wrapPanicAsError(rec),
					}
				} else if paramGID > 0 {
					contractPanicsByGID.Delete(paramGID)
				}
			}()
			rt.debug.inResourceParamsDepth++
			defer func() {
				rt.debug.inResourceParamsDepth--
			}()
			p, ok := res.paramsFn()
			if !ok {
				return wrappedReq[R]{}
			}
			return wrappedReq[R]{
				params:    p,
				hasParams: true,
			}
		},
		func(src wrappedReq[R], prev *LinkedPrevious[wrappedReq[R], wrappedReq[R]]) wrappedReq[R] {
			if prev != nil && paramsEqual(src, prev.Source) {
				src.reloadSeq = prev.Value.reloadSeq
			}
			return src
		},
		reqEqual,
		debugSubName(opts.DebugName, "extRequest"),
		nil,
	)

	alwaysChangedState := func(_, _ resourceState[R, T]) bool { return false }

	res.state = newLinkedSignalNode[wrappedReq[R], resourceState[R, T]](
		rt,
		res.extReq.Get,
		func(req wrappedReq[R], prev *LinkedPrevious[wrappedReq[R], resourceState[R, T]]) resourceState[R, T] {
			res.nextReqSeq++
			reqID := res.nextReqSeq
			prevStatus := ResourceIdle
			var prevSt *resourceState[R, T]
			if prev != nil {
				prevStatus = prev.Value.status
				prevSt = &prev.Value
			}

			if req.paramErr != nil {
				return resourceState[R, T]{
					req:            req,
					reqID:          reqID,
					valVer:         res.nextValVer(prevSt, ResourceError, res.defaultValue, false),
					errVer:         res.nextErrVer(prevSt, ResourceError, req.paramErr),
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
					valVer:         res.nextValVer(prevSt, ResourceIdle, res.defaultValue, false),
					errVer:         res.nextErrVer(prevSt, ResourceIdle, nil),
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
					valVer:         res.nextValVer(prevSt, ResourceReloading, keepVal, keepHasVal),
					errVer:         res.nextErrVer(prevSt, ResourceReloading, nil),
					status:         ResourceReloading,
					previousStatus: prevStatus,
					value:          keepVal,
					hasVal:         keepHasVal,
				}
			}

			return resourceState[R, T]{
				req:            req,
				reqID:          reqID,
				valVer:         res.nextValVer(prevSt, ResourceLoading, res.defaultValue, false),
				errVer:         res.nextErrVer(prevSt, ResourceLoading, nil),
				status:         ResourceLoading,
				previousStatus: prevStatus,
				value:          res.defaultValue,
				hasVal:         false,
			}
		},
		alwaysChangedState,
		debugSubName(opts.DebugName, "state"),
		nil,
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
		}
	}()
	res.effectRef = rt.Effect(res.runLoadEffect, EffectOptions{
		DebugName: debugSubName(opts.DebugName, "loadEffect"),
	})

	if opts.DestroyRef != nil {
		opts.DestroyRef.OnDestroy(res.Destroy)
	}
	returned = true
	return res
}

func (r *resourceImpl[R, T]) valuesEqual(a, b T) bool {
	if r.equal != nil {
		var out bool
		r.rt.withHookScope("EqualFn", true, func() {
			out = r.equal(a, b)
		})
		return out
	}
	if r.valFlags&flagComparable != 0 {
		return comparableEqualWithFlag(r.valFlags&flagFloat != 0, a, b)
	}
	return defaultFallbackEqual(a, b)
}

func (r *resourceImpl[R, T]) nextValVer(prev *resourceState[R, T], nextStatus ResourceStatus, nextVal T, nextHasVal bool) uint64 {
	if prev == nil {
		r.valVerSeq++
		return r.valVerSeq
	}
	if prev.status == ResourceError || nextStatus == ResourceError {
		r.valVerSeq++
		return r.valVerSeq
	}
	prevEff := r.defaultValue
	if prev.hasVal {
		prevEff = prev.value
	}
	nextEff := r.defaultValue
	if nextHasVal {
		nextEff = nextVal
	}
	if r.valuesEqual(prevEff, nextEff) {
		return prev.valVer
	}
	r.valVerSeq++
	return r.valVerSeq
}

func (r *resourceImpl[R, T]) nextErrVer(prev *resourceState[R, T], nextStatus ResourceStatus, nextErr error) uint64 {
	if prev == nil {
		r.errVerSeq++
		return r.errVerSeq
	}
	if prev.status != ResourceError && nextStatus != ResourceError {
		return prev.errVer
	}
	if prev.status == ResourceError && nextStatus == ResourceError && defaultFallbackEqual(prev.err, nextErr) {
		return prev.errVer
	}
	r.errVerSeq++
	return r.errVerSeq
}

func (r *resourceImpl[R, T]) peekState() resourceState[R, T] {
	prev := r.rt.setActiveConsumer(nil)
	defer r.rt.setActiveConsumer(prev)
	return r.state.Get()
}

func (r *resourceImpl[R, T]) abortInProgress() {
	if r.cancelLoad != nil {
		r.cancelLoad()
		r.cancelLoad = nil
	}
	r.activeReqID = 0
}

func (r *resourceImpl[R, T]) runLoadEffect() {
	_ = r.extReq.Get()
	st := r.peekState()

	r.abortInProgress()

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
	rt := r.rt

	go func() {
		var val T
		var err error
		var fatal any
		func() {
			gid := currentGID()
			activeFatalCatchers.Add(1)
			if gid > 0 {
				activeLoaderCount.Add(1)
				activeLoaderGIDs.Store(gid, struct{}{})
			}
			defer func() {
				if gid > 0 {
					activeLoaderGIDs.Delete(gid)
					activeLoaderCount.Add(-1)
				}
				activeFatalCatchers.Add(-1)
				if rec := recover(); rec != nil {
					if consumeDebugFatal(rec, gid) {
						fatal = rec
						return
					}
					err = wrapPanicAsError(rec)
				} else if gid > 0 {
					contractPanicsByGID.Delete(gid)
				}
			}()
			val, err = loader(ctx, reqArg)
		}()

		rt.ScheduleAsync(func() {
			if fatal != nil {
				if r.activeReqID == reqID {
					r.abortInProgress()
				}
				panic(fatal)
			}
			if r.destroyed || ctx.Err() != nil || r.activeReqID != reqID {
				return
			}
			cur := r.peekState()
			if cur.reqID != reqID {
				return
			}
			r.abortInProgress()
			if err != nil {
				r.state.rawSet(resourceState[R, T]{
					req:            reqSnap,
					reqID:          reqID,
					valVer:         r.nextValVer(&cur, ResourceError, r.defaultValue, false),
					errVer:         r.nextErrVer(&cur, ResourceError, err),
					status:         ResourceError,
					previousStatus: ResourceError,
					value:          r.defaultValue,
					hasVal:         false,
					err:            err,
				})
				return
			}
			r.state.rawSet(resourceState[R, T]{
				req:            reqSnap,
				reqID:          reqID,
				valVer:         r.nextValVer(&cur, ResourceResolved, val, true),
				errVer:         r.nextErrVer(&cur, ResourceResolved, nil),
				status:         ResourceResolved,
				previousStatus: ResourceResolved,
				value:          val,
				hasVal:         true,
			})
		})
	}()
}

func (r *resourceImpl[R, T]) checkOwner(op string) {
	r.rt.checkGoroutine(op, r.debugName)
}

func (r *resourceImpl[R, T]) Value() T {
	r.rt.enterGoroutine("Resource.Value", r.debugName)
	defer r.rt.leaveGoroutine()
	if r.valueVerComp == nil {
		r.valueVerComp = r.rt.NewComputed(func() uint64 {
			return r.state.Get().valVer
		}, SignalOptions[uint64]{DebugName: debugSubName(r.debugName, "value")})
	}
	_ = r.valueVerComp.Get()
	st := r.peekState()
	if st.status == ResourceError {
		panic(&ResourceValueError{Err: st.err})
	}
	if !st.hasVal {
		return r.defaultValue
	}
	return st.value
}

func (r *resourceImpl[R, T]) Get() (T, error) {
	r.rt.enterGoroutine("Resource.Get", r.debugName)
	defer r.rt.leaveGoroutine()
	if err := r.Error(); err != nil {
		return r.defaultValue, err
	}
	return r.Value(), nil
}

func (r *resourceImpl[R, T]) Status() ResourceStatus {
	r.rt.enterGoroutine("Resource.Status", r.debugName)
	defer r.rt.leaveGoroutine()
	if r.statusComp == nil {
		r.statusComp = r.rt.NewComputed(func() ResourceStatus {
			return r.state.Get().status
		}, SignalOptions[ResourceStatus]{DebugName: debugSubName(r.debugName, "status")})
	}
	return r.statusComp.Get()
}

func (r *resourceImpl[R, T]) IsLoading() bool {
	r.rt.enterGoroutine("Resource.IsLoading", r.debugName)
	defer r.rt.leaveGoroutine()
	if r.isLoadingComp == nil {
		r.isLoadingComp = r.rt.NewComputed(func() bool {
			s := r.state.Get().status
			return s == ResourceLoading || s == ResourceReloading
		}, SignalOptions[bool]{DebugName: debugSubName(r.debugName, "isLoading")})
	}
	return r.isLoadingComp.Get()
}

func (r *resourceImpl[R, T]) Error() error {
	r.rt.enterGoroutine("Resource.Error", r.debugName)
	defer r.rt.leaveGoroutine()
	if r.errVerComp == nil {
		r.errVerComp = r.rt.NewComputed(func() uint64 {
			return r.state.Get().errVer
		}, SignalOptions[uint64]{DebugName: debugSubName(r.debugName, "error")})
	}
	_ = r.errVerComp.Get()
	st := r.peekState()
	if st.status == ResourceError {
		return st.err
	}
	return nil
}

func (r *resourceImpl[R, T]) HasValue() bool {
	r.rt.enterGoroutine("Resource.HasValue", r.debugName)
	defer r.rt.leaveGoroutine()
	if r.hasValueComp == nil {
		r.hasValueComp = r.rt.NewComputed(func() bool {
			st := r.state.Get()
			if st.status == ResourceError {
				return false
			}
			return st.hasVal
		}, SignalOptions[bool]{DebugName: debugSubName(r.debugName, "hasValue")})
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
	st := r.peekState()
	if st.status == ResourceLocal && st.hasVal && r.valuesEqual(st.value, value) {
		return
	}

	r.abortInProgress()
	r.nextReqSeq++
	r.state.rawSet(resourceState[R, T]{
		req:            st.req,
		reqID:          r.nextReqSeq,
		valVer:         r.nextValVer(&st, ResourceLocal, value, true),
		errVer:         r.nextErrVer(&st, ResourceLocal, nil),
		status:         ResourceLocal,
		previousStatus: ResourceLocal,
		value:          value,
		hasVal:         true,
	})
}

func (r *resourceImpl[R, T]) Update(updater func(current T) T) {
	rt := r.rt
	rt.enterGoroutine("Resource.Update", r.debugName)
	defer rt.leaveGoroutine()
	rt.assertWritesAllowed()
	if r.destroyed {
		return
	}
	st := r.peekState()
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
	st := r.peekState()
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
	rt.assertSideEffectsAllowed(
		"Resource.Destroy",
		"signals: cannot call Resource.Destroy inside Resource params",
		"signals: cannot call Resource.Destroy within a computed derivation",
	)
	if r.destroyed {
		return
	}

	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)

	r.destroyed = true
	r.abortInProgress()
	r.loader = nil
	r.paramsFn = nil
	if r.effectRef != nil {
		r.effectRef.Destroy()
		r.effectRef = nil
	}
	prevC, prevTrack := rt.consumerBeforeComputation(&r.extReq.consumerNode)
	rt.consumerAfterComputation(&r.extReq.consumerNode, prevC, prevTrack)
	r.extReq.value = wrappedReq[R]{}
	r.extReq.sourceValue = wrappedReq[R]{}
	r.extReq.err = nil
	r.extReq.state = stateValue
	r.extReq.markClean()

	cur := r.peekState()
	r.state.sourceValue = wrappedReq[R]{}
	r.state.hasSource = false
	r.nextReqSeq++
	r.state.rawSet(resourceState[R, T]{
		reqID:          r.nextReqSeq,
		valVer:         r.nextValVer(&cur, ResourceIdle, r.defaultValue, false),
		errVer:         r.nextErrVer(&cur, ResourceIdle, nil),
		status:         ResourceIdle,
		previousStatus: cur.status,
		value:          r.defaultValue,
		hasVal:         false,
	})
}
