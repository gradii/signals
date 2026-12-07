package signals

import "fmt"

// Computed is a strictly read-only, lazily evaluated memoized signal (232 bytes for int, 1 heap allocation).
type Computed[T any] struct {
	consumerNode

	err         any
	value       T
	equal       EqualFn[T]
	computation func() T
}

// NewComputed creates a derived read-only signal that lazily evaluates computation on demand
// and caches its result (or panic) until an upstream dependency changes.
func NewComputed[T any](computation func() T, options ...SignalOptions[T]) *Computed[T] {
	if computation == nil {
		panic("signals: NewComputed computation cannot be nil")
	}
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	checkGoroutine("NewComputed", opts.DebugName)

	flags := flagUnset | flagDirty
	if opts.Equal == nil && isStrictlyComparableType[T]() {
		flags |= flagComparable
	}

	c := &Computed[T]{
		equal:       opts.Equal,
		computation: computation,
	}
	c.state = stateUnset
	c.initConsumer(opts.DebugName, flags, c)
	return c
}

// Get returns the up-to-date value of the computed signal, pulling pending upstream updates if needed.
func (c *Computed[T]) Get() T {
	enterGoroutine("Computed.Get", c.debugName)
	defer leaveGoroutine()

	producerUpdateValueVersion(&c.consumerNode)
	producerAccessed(&c.producerNode)

	if c.state == stateErrored {
		panic(c.err)
	}
	return c.value
}

// String formats the current computed value and optional DebugName without tracking a dependency.
func (c *Computed[T]) String() string {
	enterGoroutine("Computed.String", c.debugName)
	defer leaveGoroutine()

	val := Untrack(c.Get)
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

	oldVal := c.value
	oldState := c.state
	c.state = stateComputing
	c.addFlag(flagUnset)

	prevConsumer := consumerBeforeComputation(&c.consumerNode)
	var newVal T
	wasEqual := false
	panicked := false
	var caughtErr any

	func() {
		inComputedDepth++
		defer func() {
			inComputedDepth--
		}()
		defer consumerAfterComputation(&c.consumerNode, prevConsumer)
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
		if msg, ok := caughtErr.(string); ok && msg == cyclePanicMsg {
			c.addFlag(flagCycleErrored)
		} else {
			c.removeFlag(flagCycleErrored)
		}
		c.version++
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
