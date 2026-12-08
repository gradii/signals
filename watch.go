//go:build !race && !sigdebug

package signals

// 1:1 Go port of Angular's packages/core/primitives/signals/src/watch.ts (production ngDevMode = false).

const (
	wflagInQueue      uint8 = 1 << 0
	wflagManualNotify uint8 = 1 << 1
)

// Watch is the low-level reactive watcher primitive bound to a Runtime.
type Watch struct {
	consumerNode
	fn        func()
	schedule  func(w *Watch)
	cleanupFn func()
}

func (w *Watch) hasWFlag(f uint8) bool    { return w.wflags&f != 0 }
func (w *Watch) addWFlag(f uint8)         { w.wflags |= f }
func (w *Watch) removeWFlag(f uint8)      { w.wflags &^= f }
func (w *Watch) recomputeValue()          {}
func (w *Watch) markedDirty() {
	if w.schedule != nil {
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

// CreateWatch creates a low-level reactive watcher bound to rt for custom renderers and schedulers.
func (rt *Runtime) CreateWatch(
	fn func(),
	schedule func(w *Watch),
	allowSignalWrites bool,
) *Watch {
	w := &Watch{}
	w.initWatch(rt, fn, schedule, allowSignalWrites, "")
	return w
}

// OnCleanup registers cleanupFn on the Watch or Effect currently executing synchronously on rt.
func (rt *Runtime) OnCleanup(cleanupFn func()) {
	if cleanupFn == nil {
		return
	}
	w := rt.executingWatch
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

// Notify manually marks the watcher dirty and invokes its schedule hook, forcing the next Run() to execute.
func (w *Watch) Notify() {
	if w.fn == nil {
		return
	}
	w.addWFlag(wflagManualNotify)
	consumerMarkDirty(&w.consumerNode)
}

// Run executes the watcher's reactive function if dirty (or on its first run).
func (w *Watch) Run() {
	if w.fn == nil || w.hasFlag(flagRecomputing) {
		return
	}
	rt := w.rt
	if rt.inNotificationPhase {
		panic("signals: schedulers cannot synchronously execute watches while scheduling")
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
		if w.fn == nil {
			return
		}
	}

	w.removeFlag(flagDirty)
	w.removeWFlag(wflagManualNotify)
	prevConsumer, prevTrackID := rt.consumerBeforeComputation(&w.consumerNode)
	prevWatch := rt.executingWatch
	rt.executingWatch = w

	defer func() {
		rt.executingWatch = prevWatch
		rt.consumerAfterComputation(&w.consumerNode, prevConsumer, prevTrackID)
	}()

	w.fn()
}

// Cleanup runs and clears any currently registered cleanup callback on this watcher.
func (w *Watch) Cleanup() {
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
	prevConsumer := rt.setActiveConsumer(nil)
	prevWatch := rt.executingWatch
	rt.executingWatch = nil
	defer func() {
		rt.executingWatch = prevWatch
		rt.setActiveConsumer(prevConsumer)
	}()
	fn()
}

// Destroy disconnects the watcher from the reactive graph, runs its last cleanup once,
// and makes future Run and Notify calls no-ops.
func (w *Watch) Destroy() {
	if w.hasFlag(flagDisposed) {
		return
	}
	consumerDestroy(&w.consumerNode)
	w.fn = nil
	w.schedule = nil
	w.runCleanupUntracked()
}
