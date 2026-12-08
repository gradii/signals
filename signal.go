//go:build !race && !sigdebug

package signals

import "fmt"

// 1:1 Go port of Angular's packages/core/primitives/signals/src/signal.ts
// and packages/core/src/render3/reactivity/signal.ts (production ngDevMode = false).

// Signal is a writable reactive primitive holding a typed value T on a specific Runtime.
type Signal[T any] struct {
	producerNode
	value T
	equal EqualFn[T]
}

// NewSignal creates a writable reactive Signal bound to rt with the given initial value.
func (rt *Runtime) NewSignal[T any](initial T, options ...SignalOptions[T]) *Signal[T] {
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	var flags nodeFlags
	if opts.Equal == nil {
		flags = typeComparabilityFlags[T]()
	}
	s := &Signal[T]{
		value: initial,
		equal: opts.Equal,
	}
	s.initProducer(rt, opts.DebugName, flags)
	return s
}

// Get reads the current value and records a dependency on this Signal's Runtime active consumer
// (1:1 with Angular's signalGetFn).
func (s *Signal[T]) Get() T {
	producerAccessed(&s.producerNode)
	return s.value
}

// Set updates the signal's value if it differs from the current value according to EqualFn,
// marks live dependents dirty, and flushes pending effects unless inside Batch or a custom SetScheduler
// (1:1 with Angular's signalSetFn + signalValueChanged).
func (s *Signal[T]) Set(newValue T) {
	rt := s.rt
	if !rt.producerUpdatesAllowed() {
		rt.throwInvalidWriteToSignalError()
	}

	if !evalNodeEqual(&s.producerNode, s.equal, s.value, newValue) {
		s.value = newValue
		s.version++
		rt.producerIncrementEpoch()
		producerNotifyConsumers(&s.producerNode)
		rt.flushIfUnscheduled()
	}
}

// Update computes and sets the next value from the current value without tracking the self-read of s,
// while still tracking any other signals read inside updater (1:1 with Angular's signalUpdateFn).
func (s *Signal[T]) Update(updater func(current T) T) {
	if !s.rt.producerUpdatesAllowed() {
		s.rt.throwInvalidWriteToSignalError()
	}
	s.Set(updater(s.value))
}

// AsReadonly returns a zero-allocation read-only view of this Signal (1:1 with Angular's signalAsReadonlyFn).
func (s *Signal[T]) AsReadonly() ReadonlySignal[T] {
	return ReadonlySignal[T]{src: readonlySignalView[T]{s: s}}
}

// String formats the signal's current value without recording a reactive dependency.
func (s *Signal[T]) String() string {
	if s == nil || s.rt == nil {
		return "[Signal: <nil>]"
	}
	prev := s.rt.setActiveConsumer(nil)
	defer s.rt.setActiveConsumer(prev)
	if s.debugName != "" {
		return fmt.Sprintf("[Signal (%s): %v]", s.debugName, s.value)
	}
	return fmt.Sprintf("[Signal: %v]", s.value)
}

type readonlySignalView[T any] struct {
	s *Signal[T]
}

func (v readonlySignalView[T]) Get() T {
	return v.s.Get()
}

func (v readonlySignalView[T]) String() string {
	if v.s == nil || v.s.rt == nil {
		return "[ReadonlySignal: <nil>]"
	}
	return v.s.String()
}
