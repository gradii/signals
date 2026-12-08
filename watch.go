package signals

import "errors"

const maxFlushIterations = 100_000

// DestroyRef is a lightweight 40-byte teardown collector bound to a Runtime (aligned with Angular's DestroyRef)
// for grouping multiple EffectRefs and Resources under a single Destroy() call.
type DestroyRef struct {
	rt        *Runtime
	fns       []func()
	destroyed bool
}

// NewDestroyRef creates a new DestroyRef bound to rt.
func (rt *Runtime) NewDestroyRef() *DestroyRef {
	rt.mustNotBeNil()
	rt.checkGoroutine("Runtime.NewDestroyRef", "")
	return &DestroyRef{rt: rt}
}

// OnDestroy registers fn to run when Destroy() is called (or runs fn immediately if already destroyed).
func (d *DestroyRef) OnDestroy(fn func()) {
	rt := d.rt
	rt.enterGoroutine("DestroyRef.OnDestroy", "")
	defer rt.leaveGoroutine()
	if rt.inComputedDepth > 0 {
		panic("signals: cannot call DestroyRef.OnDestroy within a computed derivation")
	}
	if rt.inNotificationPhase {
		panic("signals: cannot call DestroyRef.OnDestroy during notification phase")
	}
	if fn == nil {
		return
	}
	if d.destroyed {
		prevConsumer, prevWatch := rt.pauseReactiveContext()
		defer rt.resumeReactiveContext(prevConsumer, prevWatch)
		fn()
		return
	}
	d.fns = append(d.fns, fn)
}

// Destroy runs all registered teardown callbacks once in reverse registration order (LIFO).
// If one or more callbacks panic, all remaining callbacks still execute before re-panicking the first panic.
func (d *DestroyRef) Destroy() {
	rt := d.rt
	rt.enterGoroutine("DestroyRef.Destroy", "")
	defer rt.leaveGoroutine()

	if rt.inComputedDepth > 0 {
		panic("signals: cannot call DestroyRef.Destroy within a computed derivation")
	}
	if rt.inNotificationPhase {
		panic("signals: cannot call DestroyRef.Destroy during notification phase")
	}
	if d.destroyed {
		return
	}
	d.destroyed = true
	fns := d.fns
	d.fns = nil

	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)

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
					fn()
				}(fns[i])
			}
		})
	}()
	if panicked {
		panic(firstPanic)
	}
}

// OnCleanup registers cleanupFn to run untracked before the next execution of the
// currently running Effect or Watch on this Runtime, or when it is destroyed.
// Multiple OnCleanup calls within a single run are chained in registration order
// (a single registration incurs 0 extra heap allocations).
// Panics if called outside synchronous Watch/Effect execution on this Runtime, during the
// notification phase, inside a Computed/LinkedSignal derivation, or inside a cleanup callback itself.
func (rt *Runtime) OnCleanup(cleanupFn func()) {
	rt.mustNotBeNil()
	rt.checkGoroutine("Runtime.OnCleanup", "")
	if cleanupFn == nil {
		return
	}
	if rt.inComputedDepth > 0 {
		panic("signals: OnCleanup cannot be called inside a Computed or LinkedSignal derivation")
	}
	if rt.inNotificationPhase {
		panic("signals: OnCleanup cannot be called during notification phase")
	}
	w := rt.executingWatch
	if w == nil {
		panic("signals: OnCleanup can only be called synchronously during Watch or Effect execution")
	}
	if w.hasFlag(flagDisposed) {
		prevConsumer, prevWatch := rt.pauseReactiveContext()
		defer rt.resumeReactiveContext(prevConsumer, prevWatch)
		cleanupFn()
		return
	}
	if w.cleanupFn == nil {
		w.cleanupFn = cleanupFn
		return
	}
	prevCleanup := w.cleanupFn
	w.cleanupFn = func() {
		defer cleanupFn()
		prevCleanup()
	}
}

// Watch is the low-level reactive watcher primitive bound to a Runtime (aligned with Angular's primitives/signals Watch).
type Watch struct {
	consumerNode
	fn        func()
	schedule  func(w *Watch)
	cleanupFn func()
}

// CreateWatch creates a low-level reactive watcher bound to rt without running or scheduling it initially.
// Call w.Run() or w.Notify() to initiate tracking, and call rt.OnCleanup inside fn to register teardowns.
func (rt *Runtime) CreateWatch(
	fn func(),
	schedule func(w *Watch),
	allowSignalWrites bool,
) *Watch {
	rt.mustNotBeNil()
	if fn == nil {
		panic("signals: CreateWatch fn cannot be nil")
	}
	rt.checkGoroutine("Runtime.CreateWatch", "")
	if rt.inComputedDepth > 0 {
		panic("signals: cannot call CreateWatch within a computed derivation")
	}
	w := &Watch{}
	w.initWatch(rt, fn, schedule, allowSignalWrites, "")
	return w
}

func (w *Watch) initWatch(
	rt *Runtime,
	fn func(),
	schedule func(w *Watch),
	allowSignalWrites bool,
	debugName string,
) {
	flags := flagAlwaysLive | flagLive
	if allowSignalWrites {
		flags |= flagAllowWrites
	}
	w.fn = fn
	w.schedule = schedule
	w.initConsumer(rt, debugName, flags, w)
}

func (w *Watch) recomputeValue() {}

func (w *Watch) markedDirty() {
	if w.schedule != nil && !w.hasFlag(flagDisposed) {
		w.schedule(w)
	}
}

// Notify manually marks the watcher dirty and invokes its schedule hook, forcing the next Run() to execute.
func (w *Watch) Notify() {
	rt := w.rt
	rt.enterGoroutine("Watch.Notify", w.debugName)
	defer rt.leaveGoroutine()

	if rt.inComputedDepth > 0 {
		panic("signals: cannot call Watch.Notify within a computed derivation")
	}
	if rt.inNotificationPhase {
		panic("signals: cannot call Watch.Notify during notification phase")
	}
	if w.hasFlag(flagDisposed) {
		return
	}
	w.addFlag(flagManualNotify)
	consumerMarkDirty(&w.consumerNode)
}

// Run executes the watcher's reactive function if dirty (or on its first run).
func (w *Watch) Run() {
	rt := w.rt
	rt.enterGoroutine("Watch.Run", w.debugName)
	defer rt.leaveGoroutine()

	if rt.inComputedDepth > 0 {
		panic("signals: cannot call Watch.Run within a computed derivation")
	}
	if w.hasFlag(flagDisposed) || w.fn == nil || w.hasFlag(flagRecomputing) {
		return
	}
	if rt.inNotificationPhase {
		panic("signals: schedulers cannot synchronously execute watches while scheduling")
	}

	wasManual := w.hasFlag(flagManualNotify)
	w.removeFlag(flagDirty | flagManualNotify)
	if w.version > 0 && !wasManual && !consumerPollProducersForChange(&w.consumerNode) {
		return
	}
	w.version++

	if w.cleanupFn != nil {
		w.addFlag(flagRecomputing)
		cleanupDone := false
		func() {
			defer func() {
				w.removeFlag(flagRecomputing)
				if !cleanupDone {
					clearUpstreamDirtyFirewall(&w.consumerNode)
				}
			}()
			w.runCleanupUntracked()
			cleanupDone = true
		}()
		if w.hasFlag(flagDisposed) || w.fn == nil {
			return
		}
	}

	// Clear any dirty/manual-notify flags that may have been set if cleanupFn mutated a signal
	// still attached to w's previous dependency links, since w.fn() is about to observe the latest state.
	w.removeFlag(flagDirty | flagManualNotify)
	prevConsumer := rt.consumerBeforeComputation(&w.consumerNode)
	prevWatch := rt.executingWatch
	rt.executingWatch = w

	defer func() {
		rt.executingWatch = prevWatch
		rt.consumerAfterComputation(&w.consumerNode, prevConsumer)
	}()

	w.fn()
}

// Cleanup runs and clears any currently registered cleanup callback on this watcher.
func (w *Watch) Cleanup() {
	rt := w.rt
	rt.enterGoroutine("Watch.Cleanup", w.debugName)
	defer rt.leaveGoroutine()
	if rt.inComputedDepth > 0 {
		panic("signals: cannot call Watch.Cleanup within a computed derivation")
	}
	if rt.inNotificationPhase {
		panic("signals: cannot call Watch.Cleanup during notification phase")
	}
	w.runCleanupUntracked()
}

func (w *Watch) runCleanupUntracked() {
	if w.cleanupFn == nil {
		return
	}
	fn := w.cleanupFn
	w.cleanupFn = nil
	rt := w.rt
	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)
	fn()
}

// Destroy disconnects the watcher from the reactive graph, runs its last cleanup once,
// and makes future Run and Notify calls no-ops.
func (w *Watch) Destroy() {
	rt := w.rt
	rt.enterGoroutine("Watch.Destroy", w.debugName)
	defer rt.leaveGoroutine()

	if rt.inComputedDepth > 0 {
		panic("signals: cannot call Watch.Destroy within a computed derivation")
	}
	if w.hasFlag(flagDisposed) {
		return
	}
	consumerDestroy(&w.consumerNode)
	w.fn = nil
	w.schedule = nil
	w.runCleanupUntracked()
}

// EffectOptions configures optional DestroyRef lifecycle binding and debug name for Effect.
type EffectOptions struct {
	DestroyRef *DestroyRef
	DebugName  string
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
// signals read inside fn change. Signal writes are allowed inside Effect; call rt.OnCleanup
// inside fn to register teardown callbacks.
func (rt *Runtime) Effect(fn func(), options ...EffectOptions) *EffectRef {
	rt.mustNotBeNil()
	if fn == nil {
		panic("signals: Effect fn cannot be nil")
	}
	var opts EffectOptions
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.DestroyRef != nil && opts.DestroyRef.rt != rt {
		panic("signals: DestroyRef belongs to a different Runtime")
	}
	rt.enterGoroutine("Runtime.Effect", opts.DebugName)
	defer rt.leaveGoroutine()

	if rt.inComputedDepth > 0 {
		panic("signals: cannot create Effect within a computed derivation")
	}
	if rt.inNotificationPhase {
		panic("signals: cannot create Effect during notification phase")
	}

	ref := &EffectRef{}
	ref.w.initWatch(rt, fn, enqueueDefaultEffect, true, opts.DebugName)
	ref.w.addFlag(flagDefaultEffect)

	if opts.DestroyRef != nil && opts.DestroyRef.destroyed {
		ref.w.Destroy()
		return ref
	}

	// Wrap initial synchronous run in Batch so any self-writes settle cleanly after dependency tracking finishes.
	// Destroy ref.w inside Batch's unwind if fn itself panics (so the failed Effect is not re-run during Batch unwind),
	// and also guard the full constructor return in case Batch's exit-flush panics on another Effect or inbox item.
	returned := false
	defer func() {
		if !returned {
			ref.w.Destroy()
		}
	}()

	rt.Batch(func() {
		runCompleted := false
		defer func() {
			if !runCompleted {
				ref.w.Destroy()
			}
		}()
		ref.w.Run()
		runCompleted = true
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
	if !w.hasFlag(flagInQueue) {
		w.addFlag(flagInQueue)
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

func (rt *Runtime) invokeCustomSchedulerOwner(sched func(flush func()), gen uint64) {
	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)
	rt.invokeCustomScheduler(sched, gen)
}

func (rt *Runtime) hasPendingWork() bool {
	return rt.scheduled || rt.hasInbox.Load() || len(rt.effectActive) > 0
}

func (rt *Runtime) flushIfUnscheduled() {
	if rt.batchDepth > 0 || rt.inComputedDepth > 0 || rt.inNotificationPhase {
		return
	}
	if !rt.hasPendingWork() {
		return
	}
	if rt.customScheduler != nil {
		gen := rt.schedGen.Load()
		if !rt.flushing && rt.tryClaimDispatch(gen) {
			rt.invokeCustomSchedulerOwner(rt.customScheduler, gen)
		}
		return
	}
	if !rt.flushing {
		rt.Flush()
	}
}

// SetScheduler installs (or clears when nil) a custom frame/event-loop flush scheduler on this Runtime
// and returns the previous scheduler.
//
// When non-nil, signal writes and ScheduleAsync/Resource completions coalesce into a single
// onSchedule(rt.Flush) notification per pending cycle instead of flushing synchronously on Set.
//
// Concurrency contract: when [Runtime.ScheduleAsync] or [Runtime.NewResource] is used,
// onSchedule may be invoked from arbitrary background goroutines and therefore must be
// goroutine-safe (for example, performing a non-blocking send on a buffered channel)
// and must not invoke flush() synchronously on a non-owning goroutine.
func (rt *Runtime) SetScheduler(onSchedule func(flush func())) (prev func(flush func())) {
	rt.mustNotBeNil()
	rt.enterGoroutine("Runtime.SetScheduler", "")
	defer rt.leaveGoroutine()
	if rt.inComputedDepth > 0 {
		panic("signals: cannot call SetScheduler within a computed derivation")
	}
	if rt.inNotificationPhase {
		panic("signals: cannot call SetScheduler during notification phase")
	}
	prev = rt.customScheduler
	rt.customScheduler = onSchedule
	rt.inboxMu.Lock()
	rt.asyncScheduler = onSchedule
	newGen := rt.schedGen.Add(1)
	rt.inboxMu.Unlock()
	if onSchedule != nil && !rt.flushing && rt.batchDepth == 0 && rt.hasPendingWork() {
		if rt.tryClaimDispatch(newGen) {
			rt.invokeCustomSchedulerOwner(onSchedule, newGen)
		}
	}
	return prev
}

// Batch coalesces multiple signal writes on this Runtime into a single flush cycle at the end of the outermost Batch.
func (rt *Runtime) Batch(fn func()) {
	rt.mustNotBeNil()
	if fn == nil {
		panic("signals: Batch fn cannot be nil")
	}
	rt.enterGoroutine("Runtime.Batch", "")
	defer rt.leaveGoroutine()

	if rt.inNotificationPhase {
		panic("signals: cannot call Batch during notification phase")
	}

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

// ScheduleAsync safely enqueues fn from ANY background goroutine into this Runtime's double-buffered inbox
// to execute on this Runtime's owning goroutine during the next Flush (triggering SetScheduler if configured).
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

	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)

	for i, fn := range batch {
		consumed = i + 1
		fn()
	}
	return true
}

// Flush drains all pending ScheduleAsync / Resource deliveries and executes all dirty Effects
// on this Runtime in FIFO waves on the owning goroutine until quiescent.
func (rt *Runtime) Flush() {
	rt.mustNotBeNil()
	rt.enterGoroutine("Runtime.Flush", "")
	defer rt.leaveGoroutine()

	if rt.inNotificationPhase {
		panic("signals: cannot call Flush during notification phase")
	}
	if rt.inComputedDepth > 0 {
		panic("signals: cannot call Flush within a computed derivation")
	}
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
				rt.invokeCustomSchedulerOwner(rt.customScheduler, gen)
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
				w.removeFlag(flagInQueue)
				if w.hasFlag(flagDisposed) {
					continue
				}
				w.Run()
			}
		}()
	}
}
