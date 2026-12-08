//go:build race || sigdebug

package signals

// Full-defense debug/race replacement for watch.go:
// - Guards nil Runtime, nil fn callback, and nil/zero-value *Watch;
// - Enforces goroutine ownership and 4-layer lifecycle checks (notification phase, read-only hooks,
//   Resource params, and Computed+Untrack) on CreateWatch, Notify, Run, Cleanup, and Destroy;
// - Rejects OnCleanup inside any internal hook scope or non-Watch context.

const (
	wflagInQueue      uint8 = 1 << 0
	wflagManualNotify uint8 = 1 << 1
)

type Watch struct {
	consumerNode
	fn        func()
	schedule  func(w *Watch)
	cleanupFn func()
}

func (w *Watch) mustInit() {
	if w == nil || w.rt == nil {
		panicContract("signals: cannot use nil or zero-value Watch; construct via Runtime.CreateWatch")
	}
}

func (w *Watch) hasWFlag(f uint8) bool    { return w.wflags&f != 0 }
func (w *Watch) addWFlag(f uint8)         { w.wflags |= f }
func (w *Watch) removeWFlag(f uint8)      { w.wflags &^= f }
func (w *Watch) recomputeValue()          {}
func (w *Watch) markedDirty() {
	if w.schedule != nil && !w.hasFlag(flagDisposed) {
		w.schedule(w)
	}
}

func (w *Watch) initWatch(
	rt *Runtime,
	fn func(),
	schedule func(w *Watch),
	allowSignalWrites bool,
	debugName string,
) {
	flags := flagAlwaysLive
	if allowSignalWrites {
		flags |= flagAllowWrites
	}
	w.fn = fn
	w.schedule = schedule
	w.state = stateValue
	w.initConsumer(rt, debugName, flags, w)
}

func (rt *Runtime) CreateWatch(
	fn func(),
	schedule func(w *Watch),
	allowSignalWrites bool,
) *Watch {
	rt.mustNotBeNil()
	if fn == nil {
		panicContract("signals: CreateWatch fn cannot be nil")
	}
	rt.enterGoroutine("Runtime.CreateWatch", "")
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"CreateWatch",
		"signals: cannot call CreateWatch inside Resource params",
		"signals: cannot call CreateWatch within a computed derivation",
	)
	w := &Watch{}
	w.initWatch(rt, fn, schedule, allowSignalWrites, "")
	return w
}

func (rt *Runtime) OnCleanup(cleanupFn func()) {
	rt.mustNotBeNil()
	rt.enterGoroutine("Runtime.OnCleanup", "")
	defer rt.leaveGoroutine()
	if cleanupFn == nil {
		return
	}
	if rt.inNotificationPhase {
		rt.panicContract("signals: OnCleanup cannot be called during notification phase")
	}
	if rt.debug.inResourceParamsDepth > 0 {
		rt.panicContract("signals: OnCleanup cannot be called inside Resource params")
	}
	if rt.debug.computedDepth > 0 {
		rt.panicContract("signals: OnCleanup cannot be called inside a Computed or LinkedSignal derivation")
	}
	if rt.debug.hookScope != "" {
		rt.panicContract("signals: illegal OnCleanup call inside " + rt.debug.hookScope)
	}
	w := rt.executingWatch
	if w == nil || (rt.activeConsumer != nil && rt.activeConsumer != &w.consumerNode) {
		rt.panicContract("signals: OnCleanup can only be called synchronously during Watch or Effect execution")
	}
	if w.hasFlag(flagDisposed) {
		w.execCleanupFn(cleanupFn)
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

func (w *Watch) Notify() {
	w.mustInit()
	rt := w.rt
	rt.enterGoroutine("Watch.Notify", w.debugName)
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"Watch.Notify",
		"signals: cannot call Watch.Notify inside Resource params",
		"signals: cannot call Watch.Notify within a computed derivation",
	)
	if w.hasFlag(flagDisposed) {
		return
	}
	w.addWFlag(wflagManualNotify)
	consumerMarkDirty(&w.consumerNode)
}

func (w *Watch) Run() {
	w.mustInit()
	rt := w.rt
	rt.enterGoroutine("Watch.Run", w.debugName)
	defer rt.leaveGoroutine()
	if rt.inNotificationPhase {
		rt.panicContract("signals: schedulers cannot synchronously execute watches while scheduling")
	}
	rt.assertSideEffectsAllowed(
		"Watch.Run",
		"signals: cannot call Watch.Run inside Resource params",
		"signals: cannot call Watch.Run within a computed derivation",
	)
	if w.hasFlag(flagDisposed) || w.fn == nil || w.hasFlag(flagRecomputing) {
		return
	}

	wasManual := w.hasWFlag(wflagManualNotify)
	w.removeFlag(flagDirty)
	w.removeWFlag(wflagManualNotify)
	if w.version > 0 && !wasManual && !consumerPollProducersForChange(&w.consumerNode) {
		return
	}
	w.version++

	if w.cleanupFn != nil {
		w.addFlag(flagRecomputing)
		func() {
			defer w.removeFlag(flagRecomputing)
			w.runCleanupUntracked()
		}()
		if w.hasFlag(flagDisposed) || w.fn == nil {
			return
		}
	}

	w.removeFlag(flagDirty)
	w.removeWFlag(wflagManualNotify)
	prevConsumer, prevTrackID := rt.consumerBeforeComputation(&w.consumerNode)
	prevWatch := rt.executingWatch
	prevScope := rt.debug.hookScope
	rt.executingWatch = w
	rt.debug.hookScope = ""

	defer func() {
		rt.debug.hookScope = prevScope
		rt.executingWatch = prevWatch
		rt.consumerAfterComputation(&w.consumerNode, prevConsumer, prevTrackID)
	}()

	w.fn()
}

func (w *Watch) Cleanup() {
	w.mustInit()
	rt := w.rt
	rt.enterGoroutine("Watch.Cleanup", w.debugName)
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"Watch.Cleanup",
		"signals: cannot call Watch.Cleanup inside Resource params",
		"signals: cannot call Watch.Cleanup within a computed derivation",
	)
	w.runCleanupUntracked()
}

func (w *Watch) runCleanupUntracked() {
	if w.cleanupFn == nil {
		return
	}
	fn := w.cleanupFn
	w.cleanupFn = nil
	w.execCleanupFn(fn)
}

func (w *Watch) execCleanupFn(fn func()) {
	rt := w.rt
	prevWatch := rt.executingWatch
	rt.executingWatch = nil
	defer func() {
		rt.executingWatch = prevWatch
	}()
	rt.withHookScope("OnCleanup", false, fn)
}

func (w *Watch) Destroy() {
	w.mustInit()
	rt := w.rt
	rt.enterGoroutine("Watch.Destroy", w.debugName)
	defer rt.leaveGoroutine()
	rt.assertSideEffectsAllowed(
		"Watch.Destroy",
		"signals: cannot call Watch.Destroy inside Resource params",
		"signals: cannot call Watch.Destroy within a computed derivation",
	)
	if w.hasFlag(flagDisposed) {
		return
	}
	consumerDestroy(&w.consumerNode)
	w.fn = nil
	w.schedule = nil
	w.runCleanupUntracked()
}
