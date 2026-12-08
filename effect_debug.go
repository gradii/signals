//go:build race || sigdebug

package signals

import "errors"

// Full-defense debug/race replacement for effect.go:
// - Guards nil Runtime, nil callbacks, cross-Runtime DestroyRef, and nil/zero-value *DestroyRef & *EffectRef;
// - Enforces goroutine ownership and 4-layer lifecycle checks across Effect, DestroyRef, SetScheduler, Batch, and Flush;
// - Wraps DestroyRef, SetScheduler, and ScheduleAsync callbacks in hook scopes forbidding OnCleanup.

type DestroyRef struct {
	rt        *Runtime
	fns       []func()
	destroyed bool
}

func (d *DestroyRef) mustInit() {
	if d == nil || d.rt == nil {
		panicContract("signals: cannot use nil or zero-value DestroyRef; construct via Runtime.NewDestroyRef")
	}
}

func (rt *Runtime) NewDestroyRef() *DestroyRef {
	rt.mustNotBeNil()
	rt.enterGoroutine("Runtime.NewDestroyRef", "")
	defer rt.leaveGoroutine()
	if rt.debug.readOnlyHook {
		rt.panicContract("signals: illegal NewDestroyRef call inside " + rt.debug.hookScope)
	}
	return &DestroyRef{rt: rt}
}

func (d *DestroyRef) OnDestroy(fn func()) {
	d.mustInit()
	rt := d.rt
	rt.enterGoroutine("DestroyRef.OnDestroy", "")
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"DestroyRef.OnDestroy",
		"signals: cannot call DestroyRef.OnDestroy inside Resource params",
		"signals: cannot call DestroyRef.OnDestroy within a computed derivation",
	)
	if fn == nil {
		return
	}
	if d.destroyed {
		rt.withHookScope("DestroyRef", false, fn)
		return
	}
	d.fns = append(d.fns, fn)
}

func (d *DestroyRef) Destroy() {
	d.mustInit()
	rt := d.rt
	rt.enterGoroutine("DestroyRef.Destroy", "")
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"DestroyRef.Destroy",
		"signals: cannot call DestroyRef.Destroy inside Resource params",
		"signals: cannot call DestroyRef.Destroy within a computed derivation",
	)
	if d.destroyed {
		return
	}
	d.destroyed = true
	fns := d.fns
	d.fns = nil

	var firstPanic any
	panicked := false
	func() {
		defer func() {
			if rec := recover(); rec != nil && !panicked {
				panicked = true
				firstPanic = rec
			}
		}()
		rt.Batch(func() {
			for i := len(fns) - 1; i >= 0; i-- {
				func(fn func()) {
					defer func() {
						if rec := recover(); rec != nil && !panicked {
							panicked = true
							firstPanic = rec
						}
					}()
					rt.withHookScope("DestroyRef", false, fn)
				}(fns[i])
			}
		})
	}()
	if panicked {
		panic(firstPanic)
	}
}

type EffectRef struct {
	w Watch
}

func (e *EffectRef) Destroy() {
	if e == nil || e.w.rt == nil {
		panicContract("signals: cannot use nil or zero-value EffectRef; construct via Runtime.Effect")
	}
	e.w.Destroy()
}

func (rt *Runtime) Effect(fn func(), options ...EffectOptions) *EffectRef {
	rt.mustNotBeNil()
	if fn == nil {
		panicContract("signals: Effect fn cannot be nil")
	}
	var opts EffectOptions
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.DestroyRef != nil {
		opts.DestroyRef.mustInit()
		if opts.DestroyRef.rt != rt {
			panicContract("signals: DestroyRef belongs to a different Runtime")
		}
	}
	rt.enterGoroutine("Runtime.Effect", opts.DebugName)
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"Effect",
		"signals: cannot create Effect inside Resource params",
		"signals: cannot create Effect within a computed derivation",
	)

	ref := &EffectRef{}
	ref.w.initWatch(rt, fn, enqueueDefaultEffect, true, opts.DebugName)

	if opts.DestroyRef != nil && opts.DestroyRef.destroyed {
		ref.w.Destroy()
		return ref
	}

	returned := false
	defer func() {
		if !returned {
			ref.w.Destroy()
		}
	}()
	rt.Batch(func() {
		runOK := false
		defer func() {
			if !runOK {
				ref.w.Destroy()
			}
		}()
		ref.w.Run()
		runOK = true
	})

	if opts.DestroyRef != nil {
		opts.DestroyRef.OnDestroy(ref.Destroy)
	}
	returned = true
	return ref
}

func enqueueDefaultEffect(w *Watch) {
	if w.hasFlag(flagDisposed) {
		return
	}
	rt := w.rt
	if !w.hasWFlag(wflagInQueue) {
		w.addWFlag(wflagInQueue)
		rt.effectActive = append(rt.effectActive, w)
	}
	rt.scheduled = true
	if rt.batchDepth > 0 {
		rt.batchDirty = true
	}
}

func (rt *Runtime) tryClaimDispatch(gen uint64) bool {
	if gen == 0 {
		return false
	}
	for {
		cur := rt.dispatchedGen.Load()
		if cur >= gen {
			return false
		}
		if rt.dispatchedGen.CompareAndSwap(cur, gen) {
			return true
		}
	}
}

func (rt *Runtime) invokeCustomScheduler(sched func(flush func()), gen uint64) {
	if sched == nil || rt.schedGen.Load() != gen {
		rt.dispatchedGen.CompareAndSwap(gen, 0)
		return
	}
	panicked := true
	defer func() {
		if panicked {
			rt.dispatchedGen.CompareAndSwap(gen, 0)
		}
	}()
	sched(rt.flushFn)
	panicked = false
}

func (rt *Runtime) invokeSchedulerOnOwner(sched func(flush func()), gen uint64) {
	rt.withHookScope("SetScheduler", false, func() {
		rt.invokeCustomScheduler(sched, gen)
	})
}

func (rt *Runtime) hasPendingWork() bool {
	return rt.scheduled || rt.hasInbox.Load() || len(rt.effectActive) > 0
}

func (rt *Runtime) flushIfUnscheduled() {
	if rt.batchDepth > 0 || rt.inNotificationPhase || !rt.hasPendingWork() {
		return
	}
	if rt.customScheduler != nil {
		gen := rt.schedGen.Load()
		if !rt.flushing && rt.tryClaimDispatch(gen) {
			rt.invokeSchedulerOnOwner(rt.customScheduler, gen)
		}
		return
	}
	if !rt.flushing {
		rt.Flush()
	}
}

func (rt *Runtime) SetScheduler(onSchedule func(flush func())) (prev func(flush func())) {
	rt.mustNotBeNil()
	rt.enterGoroutine("Runtime.SetScheduler", "")
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"SetScheduler",
		"signals: cannot call SetScheduler inside Resource params",
		"signals: cannot call SetScheduler within a computed derivation",
	)
	prev = rt.customScheduler
	rt.customScheduler = onSchedule
	rt.inboxMu.Lock()
	rt.asyncScheduler = onSchedule
	newGen := rt.schedGen.Add(1)
	rt.inboxMu.Unlock()
	if onSchedule != nil && !rt.flushing && rt.batchDepth == 0 && rt.hasPendingWork() {
		if rt.tryClaimDispatch(newGen) {
			rt.invokeSchedulerOnOwner(onSchedule, newGen)
		}
	}
	return prev
}

func (rt *Runtime) Batch(fn func()) {
	rt.mustNotBeNil()
	if fn == nil {
		panicContract("signals: Batch fn cannot be nil")
	}
	rt.enterGoroutine("Runtime.Batch", "")
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"Batch",
		"signals: cannot call Batch inside Resource params",
		"signals: cannot call Batch within a computed derivation",
	)

	rt.batchDepth++
	defer func() {
		rt.batchDepth--
		if rt.batchDepth == 0 {
			dirty := rt.batchDirty
			rt.batchDirty = false
			if dirty || rt.hasPendingWork() {
				rt.flushIfUnscheduled()
			}
		}
	}()

	fn()
}

func (rt *Runtime) ScheduleAsync(fn func()) {
	rt.mustNotBeNil()
	if fn == nil {
		return
	}

	rt.inboxMu.Lock()
	rt.inboxActive = append(rt.inboxActive, fn)
	rt.hasInbox.Store(true)
	sched := rt.asyncScheduler
	gen := rt.schedGen.Load()
	rt.inboxMu.Unlock()

	if sched != nil && rt.schedGen.Load() == gen {
		if rt.tryClaimDispatch(gen) {
			rt.invokeCustomScheduler(sched, gen)
		}
	}
}

func (rt *Runtime) drainInbox() bool {
	if !rt.hasInbox.Load() {
		return false
	}

	rt.inboxMu.Lock()
	batch := rt.inboxActive
	if len(batch) == 0 {
		rt.hasInbox.Store(false)
		rt.inboxMu.Unlock()
		return false
	}
	rt.inboxActive = rt.inboxSpare[:0]
	rt.inboxSpare = nil
	rt.hasInbox.Store(false)
	rt.inboxMu.Unlock()

	consumed := 0
	defer func() {
		if consumed < len(batch) {
			rem := batch[consumed:]
			rt.inboxMu.Lock()
			if len(rt.inboxActive) == 0 {
				rt.inboxActive = append(rt.inboxActive[:0], rem...)
			} else {
				combined := make([]func(), 0, len(rem)+len(rt.inboxActive))
				combined = append(combined, rem...)
				combined = append(combined, rt.inboxActive...)
				rt.inboxActive = combined
			}
			rt.hasInbox.Store(true)
			rt.inboxMu.Unlock()
		}
		clear(batch)
		rt.inboxMu.Lock()
		if cap(batch) > cap(rt.inboxSpare) {
			rt.inboxSpare = batch[:0]
		}
		rt.inboxMu.Unlock()
	}()

	rt.withHookScope("ScheduleAsync", false, func() {
		for i, fn := range batch {
			consumed = i + 1
			fn()
		}
	})
	return true
}

func (rt *Runtime) Flush() {
	rt.mustNotBeNil()
	rt.enterGoroutine("Runtime.Flush", "")
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"Flush",
		"signals: cannot call Flush inside Resource params",
		"signals: cannot call Flush within a computed derivation",
	)
	if rt.flushing {
		return
	}
	rt.dispatchedGen.Store(0)
	if !rt.hasPendingWork() {
		return
	}

	rt.flushing = true
	loopExceeded := false
	defer func() {
		rt.flushing = false
		if !loopExceeded && rt.customScheduler != nil && rt.batchDepth == 0 && rt.hasPendingWork() {
			gen := rt.schedGen.Load()
			rt.dispatchedGen.CompareAndSwap(gen, 0)
			if rt.tryClaimDispatch(gen) {
				rt.invokeSchedulerOnOwner(rt.customScheduler, gen)
			}
		}
	}()

	iterations := 0
	for {
		drained := false
		if rt.hasInbox.Load() {
			drained = rt.drainInbox()
		}

		if !rt.hasPendingWork() {
			rt.dispatchedGen.Store(0)
			if !rt.hasPendingWork() {
				break
			}
			continue
		}

		rt.scheduled = false
		batch := rt.effectActive
		if len(batch) == 0 {
			if drained {
				iterations++
				if iterations > maxFlushIterations {
					loopExceeded = true
					panic(errors.New("signals: possible infinite effect update loop detected"))
				}
			}
			continue
		}

		iterations++
		if iterations > maxFlushIterations {
			loopExceeded = true
			panic(errors.New("signals: possible infinite effect update loop detected"))
		}
		rt.effectActive = rt.effectSpare[:0]
		rt.effectSpare = nil

		func() {
			consumed := 0
			defer func() {
				if consumed < len(batch) {
					rem := batch[consumed:]
					if len(rt.effectActive) == 0 {
						rt.effectActive = append(rt.effectActive[:0], rem...)
					} else {
						combined := make([]*Watch, 0, len(rem)+len(rt.effectActive))
						combined = append(combined, rem...)
						combined = append(combined, rt.effectActive...)
						rt.effectActive = combined
					}
					rt.scheduled = true
				}
				clear(batch)
				if cap(batch) > cap(rt.effectSpare) {
					rt.effectSpare = batch[:0]
				}
			}()

			for i, w := range batch {
				consumed = i + 1
				w.removeWFlag(wflagInQueue)
				if w.hasFlag(flagDisposed) {
					continue
				}
				w.Run()
			}
		}()
	}
}
