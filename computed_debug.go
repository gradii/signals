//go:build race || sigdebug

package signals

import "fmt"

// Full-defense debug/race replacement for computed.go:
// - Guards nil Runtime, nil fn callback, and nil/zero-value *Computed[T];
// - Enforces goroutine ownership and tracks computedDepth across c.fn() so Untrack-wrapped writes/side-effects panic;
// - Wraps Computed.String in a read-only hook scope blocking OnCleanup, writes, and side-effects.
type Computed[T any] struct {
	consumerNode
	value T
	err   any
	fn    func() T
	equal EqualFn[T]
}

func (c *Computed[T]) mustInit() {
	if c == nil || c.rt == nil {
		panicContract("signals: cannot use nil or zero-value Computed; construct via Runtime.NewComputed")
	}
}

func (rt *Runtime) NewComputed[T any](fn func() T, options ...SignalOptions[T]) *Computed[T] {
	rt.mustNotBeNil()
	if fn == nil {
		panicContract("signals: NewComputed fn cannot be nil")
	}
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.enterGoroutine("Runtime.NewComputed", opts.DebugName)
	defer rt.leaveGoroutine()
	flags := flagDirty
	if opts.Equal == nil {
		flags |= typeComparabilityFlags[T]()
	}
	c := &Computed[T]{
		fn:    fn,
		equal: opts.Equal,
	}
	c.state = stateUnset
	c.initConsumer(rt, opts.DebugName, flags, c)
	return c
}

func (c *Computed[T]) Get() T {
	c.mustInit()
	c.rt.enterGoroutine("Computed.Get", c.debugName)
	defer c.rt.leaveGoroutine()

	producerUpdateValueVersion(&c.consumerNode)
	producerAccessed(&c.producerNode)

	if c.state == stateErrored {
		panic(c.err)
	}
	return c.value
}

func (c *Computed[T]) recomputeValue() {
	if c.state == stateComputing {
		panic(cyclePanicMsg)
	}

	rt := c.rt
	oldValue := c.value
	oldState := c.state
	c.state = stateComputing

	prevConsumer, prevTrackID := rt.consumerBeforeComputation(&c.consumerNode)
	var newValue T
	wasEqual := false
	errored := false
	var caught any

	func() {
		defer func() {
			if rec := recover(); rec != nil {
				errored = true
				caught = rec
			}
			rt.consumerAfterComputation(&c.consumerNode, prevConsumer, prevTrackID)
		}()

		func() {
			rt.debug.computedDepth++
			defer func() {
				rt.debug.computedDepth--
			}()
			newValue = c.fn()
		}()

		rt.setActiveConsumer(nil)
		wasEqual = oldState == stateValue && evalNodeEqual(&c.producerNode, c.equal, oldValue, newValue)
	}()

	if errored {
		var zero T
		c.value = zero
		c.err = caught
		c.state = stateErrored
		c.version++
		return
	}

	c.err = nil
	c.state = stateValue
	if wasEqual {
		c.value = oldValue
		return
	}
	c.value = newValue
	c.version++
}

func (c *Computed[T]) markedDirty() {}

func (c *Computed[T]) String() string {
	if c == nil || c.rt == nil {
		return "[Computed: <nil>]"
	}
	rt := c.rt
	rt.enterGoroutine("Computed.String", c.debugName)
	defer rt.leaveGoroutine()
	var out string
	rt.withHookScope("Computed.String", true, func() {
		val := c.Get()
		if c.debugName != "" {
			out = fmt.Sprintf("[Computed (%s): %v]", c.debugName, val)
		} else {
			out = fmt.Sprintf("[Computed: %v]", val)
		}
	})
	return out
}
