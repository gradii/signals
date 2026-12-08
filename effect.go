//go:build !race && !sigdebug

package signals

import "errors"

// 1:1 Go port of Angular's packages/core/src/render3/reactivity/effect.ts,
// root_effect_scheduler.ts, and linker/destroy_ref.ts (production ngDevMode = false).

// DestroyRef is a lightweight 40-byte teardown collector bound to a Runtime (aligned with Angular's DestroyRef)
// for grouping multiple EffectRefs and Resources under a single Destroy() call.
type DestroyRef struct {
	rt        *Runtime
	fns       []func()
	destroyed bool
}

// NewDestroyRef creates a lightweight 40-byte teardown collector bound to rt.
func (rt *Runtime) NewDestroyRef() *DestroyRef {
	return &DestroyRef{rt: rt}
}

// OnDestroy registers fn to run when Destroy is called (or immediately untracked if already destroyed).
func (d *DestroyRef) OnDestroy(fn func()) {
	if fn == nil {
		return
	}
	if d.destroyed {
		prev := d.rt.setActiveConsumer(nil)
		defer d.rt.setActiveConsumer(prev)
		fn()
		return
	}
	d.fns = append(d.fns, fn)
}

// Destroy runs all registered teardown callbacks in LIFO order, guaranteeing every callback executes
// even if an earlier callback panics, and re-panics the first panic encountered.
func (d *DestroyRef) Destroy() {
	if d.destroyed {
		return
	}
	rt := d.rt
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
					prev := rt.setActiveConsumer(nil)
					defer rt.setActiveConsumer(prev)
					fn()
				}(fns[i])
			}
		})
	}()
	if panicked {
		panic(firstPanic)
	}
}

// EffectRef is a handle to a running reactive Effect (224 bytes, 1 heap allocation).
type EffectRef struct {
	w Watch
}

// Destroy permanently stops the effect, disconnects it from all signals, and runs its cleanup.
func (e *EffectRef) Destroy() {
	e.w.Destroy()
}

// Effect creates and runs a reactive side-effect bound to rt that automatically re-executes whenever
// signals read inside fn change.
func (rt *Runtime) Effect(fn func(), options ...EffectOptions) *EffectRef {
	var opts EffectOptions
	if len(options) > 0 {
		opts = options[0]
	}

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

func (rt *Runtime) invokeSchedulerUntracked(sched func(flush func()), gen uint64) {
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	rt.invokeCustomScheduler(sched, gen)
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
			rt.invokeSchedulerUntracked(rt.customScheduler, gen)
		}
		return
	}
	if !rt.flushing {
		rt.Flush()
	}
}

// SetScheduler installs (or clears when nil) a custom frame/event-loop flush scheduler on this Runtime
// and returns the previous scheduler.
func (rt *Runtime) SetScheduler(onSchedule func(flush func())) (prev func(flush func())) {
	prev = rt.customScheduler
	rt.customScheduler = onSchedule
	rt.inboxMu.Lock()
	rt.asyncScheduler = onSchedule
	newGen := rt.schedGen.Add(1)
	rt.inboxMu.Unlock()
	if onSchedule != nil && !rt.flushing && rt.batchDepth == 0 && rt.hasPendingWork() {
		if rt.tryClaimDispatch(newGen) {
			rt.invokeSchedulerUntracked(onSchedule, newGen)
		}
	}
	return prev
}

// Batch coalesces multiple signal writes on this Runtime into a single flush cycle at the end of the outermost Batch.
func (rt *Runtime) Batch(fn func()) {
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

// ScheduleAsync enqueues fn from any background goroutine to execute on this Runtime's owning goroutine during rt.Flush().
func (rt *Runtime) ScheduleAsync(fn func()) {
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
	prev := rt.setActiveConsumer(nil)
	defer func() {
		rt.setActiveConsumer(prev)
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

	for i, fn := range batch {
		consumed = i + 1
		fn()
	}
	return true
}

// Flush drains all pending ScheduleAsync deliveries and executes all scheduled dirty Effects on this
// Runtime in FIFO waves until quiescent.
func (rt *Runtime) Flush() {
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
				rt.invokeSchedulerUntracked(rt.customScheduler, gen)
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
