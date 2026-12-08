package signals

import "fmt"

// LinkedPrevious holds the previous source and derived value passed to [Runtime.NewLinkedSignalWithPrev].
// The *LinkedPrevious pointer passed to computation is borrowed for the duration of that call;
// dereference and copy (*prev) if retaining it across calls.
type LinkedPrevious[S, D any] struct {
	Source S
	Value  D
}

// LinkedSignalOptions configures optional equality predicate, debug name, and Set interceptor for LinkedSignal.
type LinkedSignalOptions[D any] struct {
	Equal     EqualFn[D]
	DebugName string
	// Set optionally intercepts Set and Update calls on a LinkedSignal, receiving the proposed
	// new value and rawSet to apply an internal state update directly (or route writes upstream).
	Set func(value D, rawSet func(D))
}

type linkedHandle[D any] interface {
	signalReader[D]
	Set(D)
	Update(func(D) D)
	AsReadonly() ReadonlySignal[D]
}

// LinkedSignal is a writable derived signal bound to a Runtime whose value automatically resets
// whenever its upstream dependencies change while allowing manual Set/Update overrides in between.
type LinkedSignal[T any] struct {
	h linkedHandle[T]
}

// NewLinkedSignal creates a writable derived signal bound to rt from computation.
func (rt *Runtime) NewLinkedSignal[T any](computation func() T, options ...LinkedSignalOptions[T]) *LinkedSignal[T] {
	rt.mustNotBeNil()
	if computation == nil {
		panic("signals: NewLinkedSignal computation cannot be nil")
	}
	var opts LinkedSignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.checkGoroutine("Runtime.NewLinkedSignal", opts.DebugName)

	node := newLinkedSignalNode[T, T](
		rt,
		computation,
		nil,
		nil,
		opts.Equal,
		opts.DebugName,
		opts.Set,
	)
	return &LinkedSignal[T]{h: node}
}

// NewLinkedSignalWithPrev creates a writable derived signal bound to rt from an explicit source function
// and a computation function that receives both the new source value and the previous {Source, Value} pair.
func (rt *Runtime) NewLinkedSignalWithPrev[S, D any](
	source func() S,
	computation func(src S, prev *LinkedPrevious[S, D]) D,
	options ...LinkedSignalOptions[D],
) *LinkedSignal[D] {
	rt.mustNotBeNil()
	if source == nil || computation == nil {
		panic("signals: NewLinkedSignalWithPrev source and computation cannot be nil")
	}
	var opts LinkedSignalOptions[D]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.checkGoroutine("Runtime.NewLinkedSignalWithPrev", opts.DebugName)

	node := newLinkedSignalNode[S, D](
		rt,
		nil,
		source,
		computation,
		opts.Equal,
		opts.DebugName,
		opts.Set,
	)
	return &LinkedSignal[D]{h: node}
}

// Get returns the up-to-date value of the linked signal, tracking the dependency if within a reactive context.
func (l *LinkedSignal[T]) Get() T {
	return l.h.Get()
}

// Set manually overrides the linked signal's current value until its upstream dependencies next change.
func (l *LinkedSignal[T]) Set(value T) {
	l.h.Set(value)
}

// Update pulls the latest value without tracking the self-read and writes back the updated value.
func (l *LinkedSignal[T]) Update(updater func(current T) T) {
	l.h.Update(updater)
}

// AsReadonly returns a zero-allocation read-only projection of this LinkedSignal.
func (l *LinkedSignal[T]) AsReadonly() ReadonlySignal[T] {
	return l.h.AsReadonly()
}

// String formats the current linked signal value and optional DebugName.
func (l *LinkedSignal[T]) String() string {
	if l == nil || l.h == nil {
		return "[LinkedSignal: <nil>]"
	}
	return l.h.String()
}

type linkedSignalNode[S, D any] struct {
	consumerNode

	err         any
	sourceValue S
	value       D
	prevSlot    LinkedPrevious[S, D]
	hasSource   bool

	shorthand   func() D
	source      func() S
	computePrev func(src S, prev *LinkedPrevious[S, D]) D
	equal       EqualFn[D]
	customSet   func(val D, rawSet func(D))
}

func newLinkedSignalNode[S, D any](
	rt *Runtime,
	shorthand func() D,
	source func() S,
	computePrev func(src S, prev *LinkedPrevious[S, D]) D,
	equal EqualFn[D],
	debugName string,
	customSet func(val D, rawSet func(D)),
) *linkedSignalNode[S, D] {
	flags := flagUnset | flagDirty
	if equal == nil && isStrictlyComparableType[D]() {
		flags |= flagComparable
	}
	l := &linkedSignalNode[S, D]{
		shorthand:   shorthand,
		source:      source,
		computePrev: computePrev,
		equal:       equal,
		customSet:   customSet,
	}
	l.state = stateUnset
	l.initConsumer(rt, debugName, flags, l)
	return l
}

func (l *linkedSignalNode[S, D]) AsReadonly() ReadonlySignal[D] {
	l.rt.checkGoroutine("LinkedSignal.AsReadonly", l.debugName)
	return ReadonlySignal[D]{reader: l}
}

func (l *linkedSignalNode[S, D]) Get() D {
	rt := l.rt
	rt.enterGoroutine("LinkedSignal.Get", l.debugName)
	defer rt.leaveGoroutine()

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

func (l *linkedSignalNode[S, D]) invokeCustomSet(val D) {
	rt := l.rt
	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)
	l.customSet(val, l.rawSet)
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
	l.removeFlag(flagUnset | flagCycleErrored)
	l.version++
	rt.producerIncrementEpoch()
	l.markClean()
	producerNotifyConsumers(&l.producerNode)
	rt.flushIfUnscheduled()
}

func (l *linkedSignalNode[S, D]) Update(updater func(D) D) {
	if updater == nil {
		panic("signals: LinkedSignal.Update updater cannot be nil")
	}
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
	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)

	val := l.Get()
	if l.debugName != "" {
		return fmt.Sprintf("[LinkedSignal (%s): %v]", l.debugName, val)
	}
	return fmt.Sprintf("[LinkedSignal: %v]", val)
}

func (l *linkedSignalNode[S, D]) markedDirty() {}

func (l *linkedSignalNode[S, D]) recomputeValue() {
	if l.state == stateComputing {
		panic(cyclePanicMsg)
	}

	rt := l.rt
	oldVal := l.value
	oldSrc := l.sourceValue
	oldState := l.state
	wasCycleErrored := l.hasFlag(flagCycleErrored)
	oldValid := oldState == stateValue
	oldHasPrev := oldValid && l.hasSource
	l.state = stateComputing
	l.addFlag(flagUnset)

	prevConsumer := rt.consumerBeforeComputation(&l.consumerNode)
	var newSrc S
	var newVal D
	wasEqual := false
	panicked := false
	var caughtErr any

	func() {
		rt.inComputedDepth++
		defer func() {
			rt.inComputedDepth--
		}()
		defer rt.consumerAfterComputation(&l.consumerNode, prevConsumer)
		defer func() {
			if rec := recover(); rec != nil {
				if _, isCross := rec.(*CrossGoroutineError); isCross {
					l.state = oldState
					l.addFlag(flagUnset)
					l.removeFlag(flagDirty)
					panic(rec)
				}
				panicked = true
				caughtErr = rec
			}
		}()

		if l.shorthand != nil {
			newVal = l.shorthand()
		} else {
			newSrc = l.source()
			if !oldHasPrev {
				newVal = l.computePrev(newSrc, nil)
			} else {
				l.prevSlot = LinkedPrevious[S, D]{Source: oldSrc, Value: oldVal}
				defer func() {
					l.prevSlot = LinkedPrevious[S, D]{}
				}()
				newVal = l.computePrev(newSrc, &l.prevSlot)
			}
		}
		if oldValid {
			wasEqual = evalNodeEqual(&l.producerNode, l.equal, oldVal, newVal)
		}
	}()

	if panicked {
		var zeroD D
		l.value = zeroD
		l.err = caughtErr
		l.state = stateErrored
		l.removeFlag(flagUnset)
		isCycle := false
		if msg, ok := caughtErr.(string); ok && msg == cyclePanicMsg {
			isCycle = true
			l.addFlag(flagCycleErrored)
		} else {
			l.removeFlag(flagCycleErrored)
		}
		if !(wasCycleErrored && isCycle) {
			l.version++
		}
		return
	}

	if oldValid && wasEqual {
		if l.shorthand == nil {
			l.sourceValue = newSrc
			l.hasSource = true
		}
		l.value = oldVal
		cErrClear(&l.err, &l.state, &l.producerNode)
		return
	}

	if l.shorthand == nil {
		l.sourceValue = newSrc
		l.hasSource = true
	}
	l.value = newVal
	cErrClear(&l.err, &l.state, &l.producerNode)
	l.version++
}

func cErrClear(err *any, state *valueState, p *producerNode) {
	*err = nil
	*state = stateValue
	p.removeFlag(flagUnset | flagCycleErrored)
}
