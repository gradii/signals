//go:build race || sigdebug

package signals

import "fmt"

// Full-defense debug/race replacement for signal.go:
// - Guards nil Runtime, nil/zero-value *Signal[T], and nil updater callbacks;
// - Enforces goroutine ownership and 5-layer write guards on Set/Update;
// - Wraps Signal.String and ReadonlySignal.String in read-only hook scopes blocking OnCleanup, writes, and side-effects.
type Signal[T any] struct {
	producerNode
	value T
	equal EqualFn[T]
}

func (s *Signal[T]) mustInit() {
	if s == nil || s.rt == nil {
		panicContract("signals: cannot use nil or zero-value Signal; construct via Runtime.NewSignal")
	}
}

func (rt *Runtime) NewSignal[T any](initial T, options ...SignalOptions[T]) *Signal[T] {
	rt.mustNotBeNil()
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.enterGoroutine("Runtime.NewSignal", opts.DebugName)
	defer rt.leaveGoroutine()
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

func (s *Signal[T]) Get() T {
	s.mustInit()
	s.rt.enterGoroutine("Signal.Get", s.debugName)
	defer s.rt.leaveGoroutine()
	producerAccessed(&s.producerNode)
	return s.value
}

func (s *Signal[T]) Set(newValue T) {
	s.mustInit()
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

func (s *Signal[T]) Update(updater func(current T) T) {
	s.mustInit()
	if updater == nil {
		panicContract("signals: Signal.Update updater cannot be nil")
	}
	rt := s.rt
	rt.enterGoroutine("Signal.Update", s.debugName)
	defer rt.leaveGoroutine()
	rt.assertWritesAllowed()

	s.Set(updater(s.value))
}

func (s *Signal[T]) AsReadonly() ReadonlySignal[T] {
	s.mustInit()
	s.rt.checkGoroutine("Signal.AsReadonly", s.debugName)
	return ReadonlySignal[T]{src: readonlySignalView[T]{s: s}}
}

func (s *Signal[T]) String() string {
	if s == nil || s.rt == nil {
		return "[Signal: <nil>]"
	}
	return s.formatWithScope("Signal.String")
}

func (s *Signal[T]) formatWithScope(scope string) string {
	rt := s.rt
	rt.enterGoroutine(scope, s.debugName)
	defer rt.leaveGoroutine()
	var out string
	rt.withHookScope(scope, true, func() {
		if s.debugName != "" {
			out = fmt.Sprintf("[Signal (%s): %v]", s.debugName, s.value)
		} else {
			out = fmt.Sprintf("[Signal: %v]", s.value)
		}
	})
	return out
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
	return v.s.formatWithScope("ReadonlySignal.String")
}
