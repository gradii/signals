//go:build !race && !sigdebug

package signals

import "fmt"

// 1:1 Go port of Angular's packages/core/primitives/signals/src/linked_signal.ts
// and packages/core/src/render3/reactivity/linked_signal.ts (production ngDevMode = false).

// LinkedSignal is a writable derived signal bound to a Runtime that automatically resets its value
// whenever its reactive upstream computation changes, while allowing imperative Set and Update
// overrides between upstream changes.
type LinkedSignal[D any] struct {
	h linkedSignalHandle[D]
}

type linkedSignalHandle[D any] interface {
	Get() D
	Set(newValue D)
	Update(updater func(current D) D)
	String() string
}

func identityLinkedPrev[D any](src D, _ *LinkedPrevious[D, D]) D {
	return src
}

// NewLinkedSignal creates a writable derived LinkedSignal using the shorthand computation fn
// (1:1 with Angular's createLinkedSignal(computation, identityFn, equal)).
func (rt *Runtime) NewLinkedSignal[D any](
	fn func() D,
	options ...LinkedSignalOptions[D],
) *LinkedSignal[D] {
	var opts LinkedSignalOptions[D]
	if len(options) > 0 {
		opts = options[0]
	}
	node := newLinkedSignalNode[D, D](rt, fn, identityLinkedPrev[D], opts.Equal, opts.DebugName, opts.Set)
	return &LinkedSignal[D]{h: node}
}

// NewLinkedSignalWithPrev creates a writable derived LinkedSignal with explicit source and computation
// functions, passing the previous {Source, Value} pair across subsequent upstream resets.
func (rt *Runtime) NewLinkedSignalWithPrev[S, D any](
	source func() S,
	computation func(src S, prev *LinkedPrevious[S, D]) D,
	options ...LinkedSignalOptions[D],
) *LinkedSignal[D] {
	var opts LinkedSignalOptions[D]
	if len(options) > 0 {
		opts = options[0]
	}
	node := newLinkedSignalNode[S, D](rt, source, computation, opts.Equal, opts.DebugName, opts.Set)
	return &LinkedSignal[D]{h: node}
}

// Get returns the current derived or manually overridden value and records a dependency.
func (l *LinkedSignal[D]) Get() D { return l.h.Get() }

// Set manually overrides the LinkedSignal's current value until its upstream dependencies next change.
func (l *LinkedSignal[D]) Set(newValue D) { l.h.Set(newValue) }

// Update updates the LinkedSignal's current value based on its existing value without tracking the self-read.
func (l *LinkedSignal[D]) Update(updater func(current D) D) { l.h.Update(updater) }

// AsReadonly returns a zero-allocation read-only view of this LinkedSignal.
func (l *LinkedSignal[D]) AsReadonly() ReadonlySignal[D] {
	return ReadonlySignal[D]{src: l.h}
}

// String formats the linked signal's current value without recording a reactive dependency.
func (l *LinkedSignal[D]) String() string {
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
		l.rawSetFn = l.rawSet
	}
	l.initConsumer(rt, debugName, flags, l)
	return l
}

func (l *linkedSignalNode[S, D]) Get() D {
	producerUpdateValueVersion(&l.consumerNode)
	producerAccessed(&l.producerNode)

	if l.state == stateErrored {
		panic(l.err)
	}
	return l.value
}

func (l *linkedSignalNode[S, D]) Set(newValue D) {
	rt := l.rt
	if !rt.producerUpdatesAllowed() {
		rt.throwInvalidWriteToSignalError()
	}

	if l.customSet != nil {
		prev := rt.setActiveConsumer(nil)
		defer rt.setActiveConsumer(prev)
		l.customSet(newValue, l.rawSetFn)
		return
	}
	l.rawSet(newValue)
}

func (l *linkedSignalNode[S, D]) rawSet(newValue D) {
	rt := l.rt
	if !rt.producerUpdatesAllowed() {
		rt.throwInvalidWriteToSignalError()
	}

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
	if !rt.producerUpdatesAllowed() {
		rt.throwInvalidWriteToSignalError()
	}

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
		prev := rt.setActiveConsumer(nil)
		defer rt.setActiveConsumer(prev)
		l.customSet(next, l.rawSetFn)
		return
	}
	l.rawSet(next)
}

func (l *linkedSignalNode[S, D]) String() string {
	rt := l.rt
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	val := l.Get()
	if l.debugName != "" {
		return fmt.Sprintf("[LinkedSignal (%s): %v]", l.debugName, val)
	}
	return fmt.Sprintf("[LinkedSignal: %v]", val)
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
