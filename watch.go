package signals

import (
	"errors"
	"sync"
	"sync/atomic"
)

const maxFlushIterations = 100_000

// DestroyRef is a lightweight 24-byte teardown collector (aligned with Angular's DestroyRef)
// for grouping multiple EffectRefs and Resources under a single Destroy() call.
type DestroyRef struct {
	fns       []func()
	destroyed bool
}

// NewDestroyRef creates a new DestroyRef.
func NewDestroyRef() *DestroyRef {
	checkGoroutine("NewDestroyRef", "")
	return &DestroyRef{}
}

// OnDestroy registers fn to run when Destroy() is called (or runs fn immediately if already destroyed).
func (d *DestroyRef) OnDestroy(fn func()) {
	checkGoroutine("DestroyRef.OnDestroy", "")
	if fn == nil {
		return
	}
	if d.destroyed {
		fn()
		return
	}
	d.fns = append(d.fns, fn)
}

// Destroy runs all registered teardown callbacks once in reverse registration order (LIFO).
// If one or more callbacks panic, all remaining callbacks still execute before re-panicking the first panic.
func (d *DestroyRef) Destroy() {
	enterGoroutine("DestroyRef.Destroy", "")
	defer leaveGoroutine()

	if d.destroyed {
		return
	}
	d.destroyed = true
	fns := d.fns
	d.fns = nil

	var firstPanic any
	panicked := false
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
	if panicked {
		panic(firstPanic)
	}
}

var (
	executingWatch  *Watch
	customScheduler func(flush func())
	batchDepth      int
	batchDirty      bool
	scheduled       bool
	flushing        bool
	dispatchPending atomic.Bool

	effectActive []*Watch
	effectSpare  []*Watch

	// Async delivery inbox (the ONLY mutex in the entire package; untouched when hasInbox is false).
	hasInbox       atomic.Bool
	inboxMu        sync.Mutex
	asyncScheduler func(flush func())
	inboxActive    []func()
	inboxSpare     []func()
)

// OnCleanup registers cleanupFn to run untracked before the next execution of the
// currently running Effect or Watch, or when it is destroyed.
// Multiple OnCleanup calls within a single run are chained in registration order
// (a single registration incurs 0 extra heap allocations).
// Panics if called outside synchronous Watch/Effect execution, inside a Computed/LinkedSignal
// derivation, or inside a cleanup callback itself.
func OnCleanup(cleanupFn func()) {
	checkGoroutine("OnCleanup", "")
	if cleanupFn == nil {
		return
	}
	if inComputedDepth > 0 {
		panic("signals: OnCleanup cannot be called inside a Computed or LinkedSignal derivation")
	}
	w := executingWatch
	if w == nil {
		panic("signals: OnCleanup can only be called synchronously during Watch or Effect execution")
	}
	if w.hasFlag(flagDisposed) {
		prevConsumer := setActiveConsumer(nil)
		prevWatch := executingWatch
		executingWatch = nil
		defer func() {
			executingWatch = prevWatch
			setActiveConsumer(prevConsumer)
		}()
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

// Watch is the low-level reactive watcher primitive (aligned with Angular's primitives/signals Watch).
type Watch struct {
	consumerNode
	fn        func()
	schedule  func(w *Watch)
	cleanupFn func()
}

// CreateWatch creates a low-level reactive watcher without running or scheduling it initially.
// Call w.Run() or w.Notify() to initiate tracking, and call OnCleanup inside fn to register teardowns.
func CreateWatch(
	fn func(),
	schedule func(w *Watch),
	allowSignalWrites bool,
) *Watch {
	if fn == nil {
		panic("signals: CreateWatch fn cannot be nil")
	}
	checkGoroutine("CreateWatch", "")
	w := &Watch{}
	w.initWatch(fn, schedule, allowSignalWrites, "")
	return w
}

func (w *Watch) initWatch(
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
	w.initConsumer(debugName, flags, w)
}

func (w *Watch) recomputeValue() {}

func (w *Watch) markedDirty() {
	if w.schedule != nil && !w.hasFlag(flagDisposed) {
		w.schedule(w)
	}
}

// Notify manually marks the watcher dirty and invokes its schedule hook.
func (w *Watch) Notify() {
	enterGoroutine("Watch.Notify", w.debugName)
	defer leaveGoroutine()

	if w.hasFlag(flagDisposed) {
		return
	}
	consumerMarkDirty(&w.consumerNode)
}

// Run executes the watcher's reactive function if dirty (or on its first run).
func (w *Watch) Run() {
	enterGoroutine("Watch.Run", w.debugName)
	defer leaveGoroutine()

	if w.hasFlag(flagDisposed) || w.fn == nil {
		return
	}
	if inNotificationPhase {
		panic("signals: schedulers cannot synchronously execute watches while scheduling")
	}

	w.removeFlag(flagDirty)
	if w.version > 0 && !consumerPollProducersForChange(&w.consumerNode) {
		return
	}
	w.version++

	prevConsumer := consumerBeforeComputation(&w.consumerNode)
	prevWatch := executingWatch
	executingWatch = w

	defer func() {
		executingWatch = prevWatch
		consumerAfterComputation(&w.consumerNode, prevConsumer)
	}()

	w.runCleanupUntracked()
	w.fn()
}

// Cleanup runs and clears any currently registered cleanup callback on this watcher.
func (w *Watch) Cleanup() {
	enterGoroutine("Watch.Cleanup", w.debugName)
	defer leaveGoroutine()
	w.runCleanupUntracked()
}

func (w *Watch) runCleanupUntracked() {
	if w.cleanupFn == nil {
		return
	}
	fn := w.cleanupFn
	w.cleanupFn = nil
	prevConsumer := setActiveConsumer(nil)
	prevWatch := executingWatch
	executingWatch = nil
	defer func() {
		executingWatch = prevWatch
		setActiveConsumer(prevConsumer)
	}()
	fn()
}

// Destroy disconnects the watcher from the reactive graph, runs its last cleanup once,
// and makes future Run and Notify calls no-ops.
func (w *Watch) Destroy() {
	enterGoroutine("Watch.Destroy", w.debugName)
	defer leaveGoroutine()

	if w.hasFlag(flagDisposed) {
		return
	}
	consumerDestroy(&w.consumerNode)
	w.runCleanupUntracked()
	w.fn = nil
	w.schedule = nil
}

// EffectOptions configures optional DestroyRef lifecycle binding and debug name for Effect.
type EffectOptions struct {
	DestroyRef *DestroyRef
	DebugName  string
}

// EffectRef is a handle to a running reactive Effect (216 bytes, 1 heap allocation).
type EffectRef struct {
	w Watch
}

// Destroy permanently stops the effect, disconnects it from all signals, and runs its cleanup.
func (e *EffectRef) Destroy() {
	e.w.Destroy()
}

// Effect creates and runs a reactive side-effect that automatically re-executes whenever
// signals read inside fn change. Signal writes are allowed inside Effect; call OnCleanup
// inside fn to register teardown callbacks.
func Effect(fn func(), options ...EffectOptions) *EffectRef {
	if fn == nil {
		panic("signals: Effect fn cannot be nil")
	}
	var opts EffectOptions
	if len(options) > 0 {
		opts = options[0]
	}
	enterGoroutine("Effect", opts.DebugName)
	defer leaveGoroutine()

	ref := &EffectRef{}
	ref.w.initWatch(fn, enqueueDefaultEffect, true, opts.DebugName)

	if opts.DestroyRef != nil {
		if opts.DestroyRef.destroyed {
			ref.w.Destroy()
			return ref
		}
		opts.DestroyRef.OnDestroy(ref.Destroy)
	}

	// Wrap initial synchronous run in Batch so any self-writes settle cleanly after dependency tracking finishes.
	// If the initial run panics before Effect returns, detach the watcher so no unreachable zombie consumer leaks.
	completed := false
	defer func() {
		if !completed {
			ref.w.Destroy()
		}
	}()
	Batch(ref.w.Run)
	completed = true
	return ref
}

func enqueueDefaultEffect(w *Watch) {
	if w.hasFlag(flagDisposed) {
		return
	}
	if !w.hasFlag(flagInQueue) {
		w.addFlag(flagInQueue)
		effectActive = append(effectActive, w)
	}
	scheduled = true
	if batchDepth > 0 {
		batchDirty = true
		return
	}
	if customScheduler != nil && !flushing {
		if dispatchPending.CompareAndSwap(false, true) {
			invokeCustomScheduler(customScheduler)
		}
	}
}

func invokeCustomScheduler(sched func(flush func())) {
	if sched == nil {
		dispatchPending.Store(false)
		return
	}
	panicked := true
	defer func() {
		if panicked {
			dispatchPending.Store(false)
		}
	}()
	sched(Flush)
	panicked = false
}

func hasPendingWork() bool {
	return scheduled || hasInbox.Load() || len(effectActive) > 0
}

func flushIfUnscheduled() {
	if batchDepth > 0 {
		return
	}
	if !hasPendingWork() {
		return
	}
	if customScheduler != nil {
		if !flushing && dispatchPending.CompareAndSwap(false, true) {
			invokeCustomScheduler(customScheduler)
		}
		return
	}
	if !flushing {
		Flush()
	}
}

// SetScheduler installs (or clears when nil) a custom frame/event-loop flush scheduler
// and returns the previous scheduler.
// When non-nil, signal writes and ScheduleAsync/Resource completions coalesce into a single
// onSchedule(Flush) notification per pending cycle instead of flushing synchronously on Set.
func SetScheduler(onSchedule func(flush func())) (prev func(flush func())) {
	checkGoroutine("SetScheduler", "")
	prev = customScheduler
	customScheduler = onSchedule
	inboxMu.Lock()
	asyncScheduler = onSchedule
	inboxMu.Unlock()
	dispatchPending.Store(false)
	if onSchedule != nil && !flushing && batchDepth == 0 && hasPendingWork() {
		if dispatchPending.CompareAndSwap(false, true) {
			invokeCustomScheduler(onSchedule)
		}
	}
	return prev
}

// Batch coalesces multiple signal writes into a single flush cycle at the end of the outermost Batch.
func Batch(fn func()) {
	if fn == nil {
		panic("signals: Batch fn cannot be nil")
	}
	enterGoroutine("Batch", "")
	defer leaveGoroutine()

	batchDepth++
	defer func() {
		batchDepth--
		if batchDepth == 0 && (batchDirty || hasInbox.Load()) {
			batchDirty = false
			flushIfUnscheduled()
		}
	}()

	fn()
}

// ScheduleAsync safely enqueues fn from ANY background goroutine into the double-buffered inbox
// to execute on the owning goroutine during the next Flush (triggering SetScheduler if configured).
func ScheduleAsync(fn func()) {
	if fn == nil {
		return
	}

	inboxMu.Lock()
	inboxActive = append(inboxActive, fn)
	hasInbox.Store(true)
	sched := asyncScheduler
	inboxMu.Unlock()

	if sched != nil {
		if dispatchPending.CompareAndSwap(false, true) {
			invokeCustomScheduler(sched)
		}
	}
}

func drainInbox() {
	if !hasInbox.Load() {
		return
	}

	inboxMu.Lock()
	batch := inboxActive
	if len(batch) == 0 {
		hasInbox.Store(false)
		inboxMu.Unlock()
		return
	}
	inboxActive = inboxSpare[:0]
	inboxSpare = nil
	hasInbox.Store(false)
	inboxMu.Unlock()

	consumed := 0
	defer func() {
		if consumed < len(batch) {
			rem := batch[consumed:]
			inboxMu.Lock()
			if len(inboxActive) == 0 {
				inboxActive = append(inboxActive[:0], rem...)
			} else {
				combined := make([]func(), 0, len(rem)+len(inboxActive))
				combined = append(combined, rem...)
				combined = append(combined, inboxActive...)
				inboxActive = combined
			}
			hasInbox.Store(true)
			inboxMu.Unlock()
		}
		clear(batch)
		inboxMu.Lock()
		if cap(batch) > cap(inboxSpare) {
			inboxSpare = batch[:0]
		}
		inboxMu.Unlock()
	}()

	prev := setActiveConsumer(nil)
	defer setActiveConsumer(prev)

	for i, fn := range batch {
		consumed = i + 1
		fn()
	}
}

// Flush drains all pending ScheduleAsync / Resource deliveries and executes all dirty Effects
// in FIFO waves on the owning goroutine until quiescent.
func Flush() {
	enterGoroutine("Flush", "")
	defer leaveGoroutine()

	if flushing {
		return
	}
	if !hasPendingWork() {
		dispatchPending.Store(false)
		return
	}

	flushing = true
	loopExceeded := false
	dispatchPending.Store(false)
	defer func() {
		flushing = false
		if !loopExceeded && customScheduler != nil && batchDepth == 0 && hasPendingWork() {
			if dispatchPending.CompareAndSwap(false, true) {
				invokeCustomScheduler(customScheduler)
			}
		}
	}()

	iterations := 0
	for {
		if hasInbox.Load() {
			drainInbox()
		}

		if !hasPendingWork() {
			break
		}

		scheduled = false
		iterations++
		if iterations > maxFlushIterations {
			loopExceeded = true
			panic(errors.New("signals: possible infinite effect update loop detected"))
		}

		batch := effectActive
		if len(batch) == 0 {
			continue
		}
		effectActive = effectSpare[:0]
		effectSpare = nil

		func() {
			consumed := 0
			defer func() {
				if consumed < len(batch) {
					rem := batch[consumed:]
					if len(effectActive) == 0 {
						effectActive = append(effectActive[:0], rem...)
					} else {
						combined := make([]*Watch, 0, len(rem)+len(effectActive))
						combined = append(combined, rem...)
						combined = append(combined, effectActive...)
						effectActive = combined
					}
					scheduled = true
				}
				clear(batch)
				if cap(batch) > cap(effectSpare) {
					effectSpare = batch[:0]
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
