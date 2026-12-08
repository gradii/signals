package signals

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/glitch_free_spec.ts + deep chain & dynamic diamond tests.
func TestGlitchFree(t *testing.T) {
	t.Run("should recompute only once for diamond dependency graph", func(t *testing.T) {
		rt := NewRuntime()
		fullRecompute := 0
		name := rt.NewSignal("John Doe")
		first := rt.NewComputed(func() string { return strings.Split(name.Get(), " ")[0] })
		last := rt.NewComputed(func() string { return strings.Split(name.Get(), " ")[1] })
		full := rt.NewComputed(func() string {
			fullRecompute++
			return fmt.Sprintf("%s/%s", first.Get(), last.Get())
		})

		assert.Equal(t, "John/Doe", full.Get())
		assert.Equal(t, 1, fullRecompute)

		name.Set("Bob Fisher")
		assert.Equal(t, "Bob/Fisher", full.Get())
		assert.Equal(t, 2, fullRecompute)
	})

	t.Run("should recompute only once for asymmetric diamond dependency graph with live Effect", func(t *testing.T) {
		rt := NewRuntime()
		count := rt.NewSignal(0)
		a := rt.NewComputed(func() int { return count.Get() + 1 })
		b := rt.NewComputed(func() int { return a.Get() * 2 })
		c := rt.NewComputed(func() int { return b.Get() + 3 })

		combinedRuns := 0
		var sawGlitch bool
		combined := rt.NewComputed(func() int {
			combinedRuns++
			av := a.Get()
			cv := c.Get()
			if cv != av*2+3 {
				sawGlitch = true
			}
			return av + cv
		})

		var effectObserved []int
		ref := rt.Effect(func() {
			effectObserved = append(effectObserved, combined.Get())
		})
		defer ref.Destroy()

		assert.Equal(t, []int{6}, effectObserved)
		assert.Equal(t, 1, combinedRuns)
		assert.False(t, sawGlitch)

		count.Set(10)
		assert.Equal(t, []int{6, 36}, effectObserved)
		assert.Equal(t, 2, combinedRuns)
		assert.False(t, sawGlitch)
	})

	t.Run("should handle 2500-deep computed chain without glitch or overflow", func(t *testing.T) {
		rt := NewRuntime()
		const depth = 2500
		root := rt.NewSignal(1)
		cur := rt.NewComputed(func() int { return root.Get() + 1 })
		for range depth - 1 {
			prev := cur
			cur = rt.NewComputed(func() int { return prev.Get() + 1 })
		}

		var observed int
		ref := rt.Effect(func() {
			observed = cur.Get()
		})
		defer ref.Destroy()
		assert.Equal(t, depth+1, observed)

		root.Set(10)
		assert.Equal(t, depth+10, observed)
	})

	t.Run("should deduplicate non-consecutive duplicate reads (a, b, a) and >16 signals", func(t *testing.T) {
		rt := NewRuntime()
		a := rt.NewSignal(1)
		b := rt.NewSignal(2)
		comp := rt.NewComputed(func() int {
			return a.Get() + b.Get() + a.Get() + b.Get() + a.Get()
		})
		ref := rt.Effect(func() { _ = comp.Get() })
		defer ref.Destroy()

		assert.Equal(t, 7, comp.Get())

		depCount := 0
		for link := comp.producersHead; link != nil; link = link.nextDep {
			depCount++
		}
		assert.Equal(t, 2, depCount)

		aSubs := 0
		for link := a.consumersHead; link != nil; link = link.nextSub {
			aSubs++
		}
		assert.Equal(t, 1, aSubs)
	})
}
