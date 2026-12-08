package signals

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/non_reactive_spec.ts
func TestUntrack(t *testing.T) {
	t.Run("should collapse dependency tracking inside Computed", func(t *testing.T) {
		rt := NewRuntime()
		a := rt.NewSignal(1)
		b := rt.NewSignal(2)

		runs := 0
		sum := rt.NewComputed(func() int {
			runs++
			return a.Get() + rt.Untrack(b.Get)
		})

		assert.Equal(t, 3, sum.Get())
		assert.Equal(t, 1, runs)

		b.Set(20)
		assert.Equal(t, 3, sum.Get())
		assert.Equal(t, 1, runs)

		a.Set(10)
		assert.Equal(t, 30, sum.Get())
		assert.Equal(t, 2, runs)
	})

	t.Run("should allow writing signals inside Untrack when inside Effect, and still forbid writes inside Computed", func(t *testing.T) {
		rt := NewRuntime()
		src := rt.NewSignal(1)
		sink := rt.NewSignal(0)

		ref := rt.Effect(func() {
			v := src.Get()
			rt.UntrackDo(func() {
				sink.Set(v * 10)
			})
		})
		defer ref.Destroy()
		assert.Equal(t, 10, sink.Get())

		src.Set(3)
		assert.Equal(t, 30, sink.Get())

		// Direct signal writes AND Untrack/UntrackDo-wrapped signal writes inside Computed or LinkedSignal must panic!
		badDirect := rt.NewComputed(func() int {
			sink.Set(99)
			return 1
		})
		assert.Panics(t, func() { _ = badDirect.Get() })

		badUntracked := rt.NewComputed(func() int {
			return rt.Untrack(func() int {
				sink.Set(99)
				return 1
			})
		})
		assert.Panics(t, func() { _ = badUntracked.Get() })

		badLinkedUntracked := rt.NewLinkedSignal(func() int {
			rt.UntrackDo(func() {
				sink.Set(99)
			})
			return 1
		})
		assert.Panics(t, func() { _ = badLinkedUntracked.Get() })
		assert.Equal(t, 30, sink.Get())
	})

	t.Run("should not lose dependencies of a dirty Computed pulled inside Untrack", func(t *testing.T) {
		rt := NewRuntime()
		s := rt.NewSignal(1)
		c := rt.NewComputed(func() int { return s.Get() * 2 })
		assert.Equal(t, 2, c.Get())

		rt.Batch(func() {
			s.Set(5)
			val := rt.Untrack(c.Get)
			assert.Equal(t, 10, val)
		})

		s.Set(7)
		assert.Equal(t, 14, c.Get())
	})
}
