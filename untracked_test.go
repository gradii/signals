package signals

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/non_reactive_spec.ts
func TestUntrack(t *testing.T) {
	t.Run("should collapse dependency tracking inside Computed", func(t *testing.T) {
		a := NewSignal(1)
		b := NewSignal(2)

		runs := 0
		sum := NewComputed(func() int {
			runs++
			return a.Get() + Untrack(b.Get)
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
		src := NewSignal(1)
		sink := NewSignal(0)

		ref := Effect(func(_ CleanupRegisterFn) {
			v := src.Get()
			UntrackDo(func() {
				sink.Set(v * 10)
			})
		})
		defer ref.Destroy()
		assert.Equal(t, 10, sink.Get())

		src.Set(3)
		assert.Equal(t, 30, sink.Get())

		// Direct signal writes AND Untrack/UntrackDo-wrapped signal writes inside Computed or LinkedSignal must panic!
		badDirect := NewComputed(func() int {
			sink.Set(99)
			return 1
		})
		assert.Panics(t, func() { _ = badDirect.Get() })

		badUntracked := NewComputed(func() int {
			return Untrack(func() int {
				sink.Set(99)
				return 1
			})
		})
		assert.Panics(t, func() { _ = badUntracked.Get() })

		badLinkedUntracked := NewLinkedSignal(func() int {
			UntrackDo(func() {
				sink.Set(99)
			})
			return 1
		})
		assert.Panics(t, func() { _ = badLinkedUntracked.Get() })
		assert.Equal(t, 30, sink.Get())
	})

	t.Run("should not lose dependencies of a dirty Computed pulled inside Untrack", func(t *testing.T) {
		s := NewSignal(1)
		c := NewComputed(func() int { return s.Get() * 2 })
		assert.Equal(t, 2, c.Get())

		Batch(func() {
			s.Set(5)
			val := Untrack(c.Get)
			assert.Equal(t, 10, val)
		})

		s.Set(7)
		assert.Equal(t, 14, c.Get())
	})
}
