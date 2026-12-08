package signals

import "fmt"

// Computed is a strictly read-only, lazily evaluated memoized signal bound to a Runtime (240 bytes for int, 1 heap allocation).
type Computed[T any] struct {
	consumerNode

	err         any
	value       T
	equal       EqualFn[T]
	computation func() T
}

// NewComputed creates a derived read-only signal bound to rt that lazily evaluates computation on demand
// and caches its result (or panic) until an upstream dependency changes.
func (rt *Runtime) NewComputed[T any](computation func() T, options ...SignalOptions[T]) *Computed[T] {
	rt.mustNotBeNil()
	if computation == nil {
		panic("signals: NewComputed computation cannot be nil")
	}
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	rt.checkGoroutine("Runtime.NewComputed", opts.DebugName)

	flags := flagUnset | flagDirty
	if opts.Equal == nil && isStrictlyComparableType[T]() {
		flags |= flagComparable
	}

	c := &Computed[T]{
		equal:       opts.Equal,
		computation: computation,
	}
	c.state = stateUnset
	c.initConsumer(rt, opts.DebugName, flags, c)
	return c
}

// Get returns the up-to-date value of the computed signal, pulling pending upstream updates if needed.
func (c *Computed[T]) Get() T {
	rt := c.rt
	rt.enterGoroutine("Computed.Get", c.debugName)
	defer rt.leaveGoroutine()

	producerUpdateValueVersion(&c.consumerNode)
	producerAccessed(&c.producerNode)

	if c.state == stateErrored {
		panic(c.err)
	}
	return c.value
}

// String formats the current computed value and optional DebugName without tracking a dependency.
func (c *Computed[T]) String() string {
	if c == nil || c.rt == nil {
		return "[Computed: <nil>]"
	}
	rt := c.rt
	rt.enterGoroutine("Computed.String", c.debugName)
	defer rt.leaveGoroutine()
	prevConsumer, prevWatch := rt.pauseReactiveContext()
	defer rt.resumeReactiveContext(prevConsumer, prevWatch)

	val := c.Get()
	if c.debugName != "" {
		return fmt.Sprintf("[Computed (%s): %v]", c.debugName, val)
	}
	return fmt.Sprintf("[Computed: %v]", val)
}

func (c *Computed[T]) markedDirty() {}

func (c *Computed[T]) recomputeValue() {
	if c.state == stateComputing {
		panic(cyclePanicMsg)
	}

	rt := c.rt
	oldVal := c.value
	oldState := c.state
	wasCycleErrored := c.hasFlag(flagCycleErrored)
	c.state = stateComputing
	c.addFlag(flagUnset)

	prevConsumer := rt.consumerBeforeComputation(&c.consumerNode)
	var newVal T
	wasEqual := false
	panicked := false
	var caughtErr any

	func() {
		rt.inComputedDepth++
		defer func() {
			rt.inComputedDepth--
		}()
		defer rt.consumerAfterComputation(&c.consumerNode, prevConsumer)
		defer func() {
			if rec := recover(); rec != nil {
				if _, isCross := rec.(*CrossGoroutineError); isCross {
					c.state = oldState
					c.addFlag(flagUnset)
					c.removeFlag(flagDirty)
					panic(rec)
				}
				panicked = true
				caughtErr = rec
			}
		}()

		newVal = c.computation()
		if oldState == stateValue {
			wasEqual = evalNodeEqual(&c.producerNode, c.equal, oldVal, newVal)
		}
	}()

	if panicked {
		var zero T
		c.value = zero
		c.err = caughtErr
		c.state = stateErrored
		c.removeFlag(flagUnset)
		isCycle := false
		if msg, ok := caughtErr.(string); ok && msg == cyclePanicMsg {
			isCycle = true
			c.addFlag(flagCycleErrored)
		} else {
			c.removeFlag(flagCycleErrored)
		}
		if !(wasCycleErrored && isCycle) {
			c.version++
		}
		return
	}

	c.removeFlag(flagCycleErrored)
	if oldState == stateValue && wasEqual {
		c.value = oldVal
		c.err = nil
		c.state = stateValue
		c.removeFlag(flagUnset)
		return
	}

	c.value = newVal
	c.err = nil
	c.state = stateValue
	c.removeFlag(flagUnset)
	c.version++
}
