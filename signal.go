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
	return r.reader.String()
}

// Signal is a single-goroutine writable reactive value (64 bytes for int: 1 cache line, 1 heap allocation).
type Signal[T any] struct {
	producerNode
	value T
	equal EqualFn[T]
}

// NewSignal creates a writable Signal initialized to initial.
func NewSignal[T any](initial T, options ...SignalOptions[T]) *Signal[T] {
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	checkGoroutine("NewSignal", opts.DebugName)

	flags := flagNone
	if opts.Equal == nil && isStrictlyComparableType[T]() {
		flags = flagComparable
	}
	s := &Signal[T]{
		value: initial,
		equal: opts.Equal,
	}
	s.initProducer(opts.DebugName, flags)
	return s
}

// Get returns the current value of the signal and records a dependency if read inside a reactive consumer.
func (s *Signal[T]) Get() T {
	checkGoroutine("Signal.Get", s.debugName)
	producerAccessed(&s.producerNode)
	return s.value
}

// Set updates the signal value and notifies live dependents if the new value differs according to Equal.
func (s *Signal[T]) Set(newValue T) {
	enterGoroutine("Signal.Set", s.debugName)
	defer leaveGoroutine()

	assertWritesAllowed()

	if evalNodeEqual(&s.producerNode, s.equal, s.value, newValue) {
		return
	}

	s.value = newValue
	s.version++
	producerIncrementEpoch()
	producerNotifyConsumers(&s.producerNode)
	flushIfUnscheduled()
}

// Update computes and sets a new value from the current value without tracking the read.
func (s *Signal[T]) Update(updater func(current T) T) {
	if updater == nil {
		panic("signals: Signal.Update updater cannot be nil")
	}
	enterGoroutine("Signal.Update", s.debugName)
	defer leaveGoroutine()

	assertWritesAllowed()

	next := func() T {
		prev := setActiveConsumer(nil)
		defer setActiveConsumer(prev)
		return updater(s.value)
	}()

	s.Set(next)
}

// AsReadonly returns a zero-allocation read-only view of this Signal.
func (s *Signal[T]) AsReadonly() ReadonlySignal[T] {
	checkGoroutine("Signal.AsReadonly", s.debugName)
	return ReadonlySignal[T]{reader: s}
}

// String formats the current signal value and optional DebugName.
func (s *Signal[T]) String() string {
	checkGoroutine("Signal.String", s.debugName)
	if s.debugName != "" {
		return fmt.Sprintf("[Signal (%s): %v]", s.debugName, s.value)
	}
	return fmt.Sprintf("[Signal: %v]", s.value)
}
