//go:build !race && !sigdebug

package signals

import "fmt"

// 1:1 Go port of Angular's packages/core/primitives/signals/src/computed.ts
// and packages/core/src/render3/reactivity/computed.ts (production ngDevMode = false).

// Computed is a lazily evaluated, memoized, strictly read-only derived reactive signal bound to a Runtime.
type Computed[T any] struct {
	consumerNode
	value T
	err   any
	fn    func() T
	equal EqualFn[T]
}

// NewComputed creates a lazy, memoized read-only Computed signal derived from fn on rt.
func (rt *Runtime) NewComputed[T any](fn func() T, options ...SignalOptions[T]) *Computed[T] {
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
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

// Get returns the current derived value and records a dependency (1:1 with Angular's createComputed getter).
func (c *Computed[T]) Get() T {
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

		newValue = c.fn()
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

// String formats the computed signal's current value without recording a reactive dependency.
func (c *Computed[T]) String() string {
	if c == nil || c.rt == nil {
		return "[Computed: <nil>]"
	}
	prev := c.rt.setActiveConsumer(nil)
	defer c.rt.setActiveConsumer(prev)
	val := c.Get()
	if c.debugName != "" {
		return fmt.Sprintf("[Computed (%s): %v]", c.debugName, val)
	}
	return fmt.Sprintf("[Computed: %v]", val)
}
