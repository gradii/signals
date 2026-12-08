package signals

import "fmt"

// SignalOptions configures optional equality comparison and debug label for Signal or Computed.
type SignalOptions[T any] struct {
	Equal     EqualFn[T]
	DebugName string
}

type signalReader[T any] interface {
	Get() T
	String() string
}

// ReadonlySignal is a zero-allocation read-only value projection of a writable Signal or LinkedSignal.
type ReadonlySignal[T any] struct {
	reader signalReader[T]
}

// Get returns the current value of the underlying signal, tracking the dependency if within a reactive context.
func (r ReadonlySignal[T]) Get() T {
	return r.reader.Get()
}

// String formats the current signal value and optional DebugName.
func (r ReadonlySignal[T]) String() string {
	if r.reader == nil {
		return "[ReadonlySignal: <nil>]"
	}
	return r.reader.String()
}

// Signal is a single-goroutine writable reactive value bound to a Runtime (72 bytes for int, 1 heap allocation).
type Signal[T any] struct {
	producerNode
	value T
	equal EqualFn[T]
}

// NewSignal creates a writable Signal bound to rt and initialized to initial.
func (rt *Runtime) NewSignal[T any](initial T, options ...SignalOptions[T]) *Signal[T] {
	rt.mustNotBeNil()
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.checkGoroutine("Runtime.NewSignal", opts.DebugName)

	flags := flagNone
	if opts.Equal == nil && isStrictlyComparableType[T]() {
		flags = flagComparable
	}
	s := &Signal[T]{
		value: initial,
		equal: opts.Equal,
	}
	s.initProducer(rt, opts.DebugName, flags)
	return s
}

// Get returns the current value of the signal and records a dependency if read inside a reactive consumer on the same Runtime.
func (s *Signal[T]) Get() T {
	s.rt.checkGoroutine("Signal.Get", s.debugName)
	producerAccessed(&s.producerNode)
	return s.value
}

// Set updates the signal value and notifies live dependents if the new value differs according to Equal.
func (s *Signal[T]) Set(newValue T) {
	rt := s.rt
	rt.enterGoroutine("Signal.Set", s.debugName)
	defer rt.leaveGoroutine()

	rt.assertWritesAllowed()

	if evalNodeEqual(&s.producerNode, s.equal, s.value, newValue) {
		return
	}

	s.value = newValue
	s.version++
	rt.producerIncrementEpoch()
	producerNotifyConsumers(&s.producerNode)
	rt.flushIfUnscheduled()
}

// Update computes and sets a new value from the current value without tracking the self-read.
func (s *Signal[T]) Update(updater func(current T) T) {
	if updater == nil {
		panic("signals: Signal.Update updater cannot be nil")
	}
	rt := s.rt
	rt.enterGoroutine("Signal.Update", s.debugName)
	defer rt.leaveGoroutine()

	rt.assertWritesAllowed()

	s.Set(updater(s.value))
}

// AsReadonly returns a zero-allocation read-only view of this Signal.
func (s *Signal[T]) AsReadonly() ReadonlySignal[T] {
	s.rt.checkGoroutine("Signal.AsReadonly", s.debugName)
	return ReadonlySignal[T]{reader: s}
}

// String formats the current signal value and optional DebugName.
func (s *Signal[T]) String() string {
	if s == nil || s.rt == nil {
		return "[Signal: <nil>]"
	}
	rt := s.rt
	rt.enterGoroutine("Signal.String", s.debugName)
	defer rt.leaveGoroutine()
	if rt.inNotificationPhase {
		panic("signals: cannot read signals during notification phase")
	}
	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)
	if s.debugName != "" {
		return fmt.Sprintf("[Signal (%s): %v]", s.debugName, s.value)
	}
	return fmt.Sprintf("[Signal: %v]", s.value)
}
