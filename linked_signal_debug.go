//go:build race || sigdebug

package signals

import "fmt"

// Full-defense debug/race replacement for linked_signal.go:
// - Guards nil Runtime, nil callbacks, and nil/zero-value *LinkedSignal[D];
// - Tracks computedDepth across source() and computation() to block Untrack-wrapped writes/side-effects;
// - Guards LinkedSignalOptions.Set under hook scope AND prevents stashing/calling rawSet after Set returns;
// - Wraps LinkedSignal.String in a read-only hook scope blocking OnCleanup, writes, and side-effects.
type LinkedSignal[D any] struct {
	h linkedSignalHandle[D]
}

type linkedSignalHandle[D any] interface {
	Get() D
	Set(newValue D)
	Update(updater func(current D) D)
	String() string
	checkOwner(op string)
}

func (l *LinkedSignal[D]) mustInit() {
	if l == nil || l.h == nil {
		panicContract("signals: cannot use nil or zero-value LinkedSignal; construct via Runtime.NewLinkedSignal")
	}
}

func identityLinkedPrev[D any](src D, _ *LinkedPrevious[D, D]) D {
	return src
}

func (rt *Runtime) NewLinkedSignal[D any](
	fn func() D,
	options ...LinkedSignalOptions[D],
) *LinkedSignal[D] {
	rt.mustNotBeNil()
	if fn == nil {
		panicContract("signals: NewLinkedSignal fn cannot be nil")
	}
	var opts LinkedSignalOptions[D]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.enterGoroutine("Runtime.NewLinkedSignal", opts.DebugName)
	defer rt.leaveGoroutine()
	node := newLinkedSignalNode[D, D](rt, fn, identityLinkedPrev[D], opts.Equal, opts.DebugName, opts.Set)
	return &LinkedSignal[D]{h: node}
}

func (rt *Runtime) NewLinkedSignalWithPrev[S, D any](
	source func() S,
	computation func(src S, prev *LinkedPrevious[S, D]) D,
	options ...LinkedSignalOptions[D],
) *LinkedSignal[D] {
	rt.mustNotBeNil()
	if source == nil {
		panicContract("signals: NewLinkedSignalWithPrev source cannot be nil")
	}
	if computation == nil {
		panicContract("signals: NewLinkedSignalWithPrev computation cannot be nil")
	}
	var opts LinkedSignalOptions[D]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.enterGoroutine("Runtime.NewLinkedSignalWithPrev", opts.DebugName)
	defer rt.leaveGoroutine()
	node := newLinkedSignalNode[S, D](rt, source, computation, opts.Equal, opts.DebugName, opts.Set)
	return &LinkedSignal[D]{h: node}
}

func (l *LinkedSignal[D]) Get() D {
	l.mustInit()
	return l.h.Get()
}

func (l *LinkedSignal[D]) Set(newValue D) {
	l.mustInit()
	l.h.Set(newValue)
}

func (l *LinkedSignal[D]) Update(updater func(current D) D) {
	l.mustInit()
	if updater == nil {
		panicContract("signals: LinkedSignal.Update updater cannot be nil")
	}
	l.h.Update(updater)
}

func (l *LinkedSignal[D]) AsReadonly() ReadonlySignal[D] {
	l.mustInit()
	l.h.checkOwner("LinkedSignal.AsReadonly")
	return ReadonlySignal[D]{src: l.h}
}

func (l *LinkedSignal[D]) String() string {
	if l == nil || l.h == nil {
		return "[LinkedSignal: <nil>]"
	}
	return l.h.String()
}

type linkedSignalNode[S, D any] struct {
	consumerNode

	err              any
	sourceValue      S
	value            D
	prevSlot         LinkedPrevious[S, D]
	hasSource        bool
	inCustomSetDepth int

	source      func() S
	computation func(src S, prev *LinkedPrevious[S, D]) D
	equal       EqualFn[D]
	customSet   func(val D, rawSet func(D))
	rawSetFn    func(D)
}

func newLinkedSignalNode[S, D any](
	rt *Runtime,
	source func() S,
	computation func(src S, prev *LinkedPrevious[S, D]) D,
	equal EqualFn[D],
	debugName string,
	customSet func(val D, rawSet func(D)),
) *linkedSignalNode[S, D] {
	flags := flagDirty
	if equal == nil {
		flags |= typeComparabilityFlags[D]()
	}
	l := &linkedSignalNode[S, D]{
		source:      source,
		computation: computation,
		equal:       equal,
		customSet:   customSet,
	}
	l.state = stateUnset
	if customSet != nil {
		l.rawSetFn = l.guardedCustomRawSet
	}
	l.initConsumer(rt, debugName, flags, l)
	return l
}

func (l *linkedSignalNode[S, D]) guardedCustomRawSet(newValue D) {
	l.rt.checkGoroutine("LinkedSignal.rawSet", l.debugName)
	if l.inCustomSetDepth <= 0 {
		l.rt.panicContract("signals: LinkedSignalOptions.Set rawSet callback cannot be called after Set returns")
	}
	l.rawSet(newValue)
}

func (l *linkedSignalNode[S, D]) invokeCustomSet(val D) {
	l.rt.withHookScope("LinkedSignalOptions.Set", false, func() {
		l.inCustomSetDepth++
		defer func() {
			l.inCustomSetDepth--
		}()
		l.customSet(val, l.rawSetFn)
	})
}

func (l *linkedSignalNode[S, D]) checkOwner(op string) {
	l.rt.checkGoroutine(op, l.debugName)
}

func (l *linkedSignalNode[S, D]) Get() D {
	l.rt.enterGoroutine("LinkedSignal.Get", l.debugName)
	defer l.rt.leaveGoroutine()

	producerUpdateValueVersion(&l.consumerNode)
	producerAccessed(&l.producerNode)

	if l.state == stateErrored {
		panic(l.err)
	}
	return l.value
}

func (l *linkedSignalNode[S, D]) Set(newValue D) {
	rt := l.rt
	rt.enterGoroutine("LinkedSignal.Set", l.debugName)
	defer rt.leaveGoroutine()
	rt.assertWritesAllowed()

	if l.customSet != nil {
		l.invokeCustomSet(newValue)
		return
	}
	l.rawSet(newValue)
}

func (l *linkedSignalNode[S, D]) rawSet(newValue D) {
	rt := l.rt
	rt.enterGoroutine("LinkedSignal.Set", l.debugName)
	defer rt.leaveGoroutine()
	rt.assertWritesAllowed()

	func() {
		prev := rt.setActiveConsumer(nil)
		defer rt.setActiveConsumer(prev)
		producerUpdateValueVersion(&l.consumerNode)
	}()

	if l.state == stateValue && evalNodeEqual(&l.producerNode, l.equal, l.value, newValue) {
		l.markClean()
		return
	}

	l.value = newValue
	l.err = nil
	l.state = stateValue
	l.version++
	rt.producerIncrementEpoch()
	l.markClean()
	producerNotifyConsumers(&l.producerNode)
	rt.flushIfUnscheduled()
}

func (l *linkedSignalNode[S, D]) Update(updater func(D) D) {
	rt := l.rt
	rt.enterGoroutine("LinkedSignal.Update", l.debugName)
	defer rt.leaveGoroutine()
	rt.assertWritesAllowed()

	func() {
		prev := rt.setActiveConsumer(nil)
		defer rt.setActiveConsumer(prev)
		producerUpdateValueVersion(&l.consumerNode)
	}()

	if l.state == stateErrored {
		panic(l.err)
	}

	next := updater(l.value)
	if l.customSet != nil {
		l.invokeCustomSet(next)
		return
	}
	l.rawSet(next)
}

func (l *linkedSignalNode[S, D]) String() string {
	rt := l.rt
	rt.enterGoroutine("LinkedSignal.String", l.debugName)
	defer rt.leaveGoroutine()
	var out string
	rt.withHookScope("LinkedSignal.String", true, func() {
		val := l.Get()
		if l.debugName != "" {
			out = fmt.Sprintf("[LinkedSignal (%s): %v]", l.debugName, val)
		} else {
			out = fmt.Sprintf("[LinkedSignal: %v]", val)
		}
	})
	return out
}

func (l *linkedSignalNode[S, D]) recomputeValue() {
	if l.state == stateComputing {
		panic(cyclePanicMsg)
	}

	rt := l.rt
	oldValue := l.value
	oldState := l.state
	l.state = stateComputing

	prevConsumer, prevTrackID := rt.consumerBeforeComputation(&l.consumerNode)
	var newValue D
	wasEqual := false
	errored := false
	var caught any

	func() {
		defer func() {
			l.prevSlot = LinkedPrevious[S, D]{}
			if rec := recover(); rec != nil {
				errored = true
				caught = rec
			}
			rt.consumerAfterComputation(&l.consumerNode, prevConsumer, prevTrackID)
		}()

		func() {
			rt.debug.computedDepth++
			defer func() {
				rt.debug.computedDepth--
			}()

			newSource := l.source()
			var prevArg *LinkedPrevious[S, D]
			if oldState == stateValue && l.hasSource {
				l.prevSlot = LinkedPrevious[S, D]{
					Source: l.sourceValue,
					Value:  oldValue,
				}
				prevArg = &l.prevSlot
			}
			newValue = l.computation(newSource, prevArg)
			l.sourceValue = newSource
			l.hasSource = true
		}()

		rt.setActiveConsumer(nil)
		wasEqual = oldState == stateValue && evalNodeEqual(&l.producerNode, l.equal, oldValue, newValue)
	}()

	if errored {
		var zero D
		l.value = zero
		l.err = caught
		l.state = stateErrored
		l.version++
		return
	}

	l.err = nil
	l.state = stateValue
	if wasEqual {
		l.value = oldValue
		return
	}
	l.value = newValue
	l.version++
}

func (l *linkedSignalNode[S, D]) markedDirty() {}
