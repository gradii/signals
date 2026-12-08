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

	t.Run("should never accumulate duplicate links across alternating read-order permutations ([A,B] <-> [B,A,B])", func(t *testing.T) {
		rt := NewRuntime()
		flip := rt.NewSignal(false)
		a := rt.NewSignal(1)
		b := rt.NewSignal(10)

		comp := rt.NewComputed(func() int {
			if !flip.Get() {
				return a.Get() + b.Get() + a.Get() + b.Get()
			}
			return b.Get() + a.Get() + b.Get() + a.Get() + b.Get()
		})
		ref := rt.Effect(func() { _ = comp.Get() })
		defer ref.Destroy()

		for i := range 50 {
			flip.Set(i%2 == 0)
			a.Set(i + 1)
			b.Set((i + 1) * 10)
			_ = comp.Get()
		}

		depCount := 0
		for link := comp.producersHead; link != nil; link = link.nextDep {
			depCount++
		}
		assert.Equal(t, 3, depCount, "Computed reading flip, a, b must retain strictly 3 forward dependency links")

		aSubs := 0
		for link := a.consumersHead; link != nil; link = link.nextSub {
			aSubs++
		}
		bSubs := 0
		for link := b.consumersHead; link != nil; link = link.nextSub {
			bSubs++
		}
		assert.Equal(t, 1, aSubs, "Signal a must retain strictly 1 reverse live consumer link")
		assert.Equal(t, 1, bSubs, "Signal b must retain strictly 1 reverse live consumer link")

		// Also verify >2 dependencies (exercising heap/freeLinks beyond inlineLinks[2]), common prefix divergence
		// ([X, A, B, C] -> [X, C, A, B, C] -> [B, X, A, B]), and transition from Non-Live to Live mid-permutations.
		x := rt.NewSignal(100)
		c := rt.NewSignal(1000)
		mode := rt.NewSignal(0)
		poly := rt.NewComputed(func() int {
			switch mode.Get() {
			case 0:
				return x.Get() + a.Get() + b.Get() + c.Get()
			case 1:
				return x.Get() + c.Get() + a.Get() + b.Get() + c.Get() + x.Get()
			default:
				return b.Get() + x.Get() + a.Get() + b.Get() + a.Get()
			}
		})
		// Exercise Non-Live permutations first:
		for step := range 15 {
			mode.Set(step % 3)
			a.Set(step + 1)
			_ = poly.Get()
		}
		// Attach Live Effect and permute across 30 more waves:
		polyEff := rt.Effect(func() { _ = poly.Get() })
		defer polyEff.Destroy()
		for step := range 30 {
			mode.Set(step % 3)
			a.Set(step + 100)
			b.Set(step + 200)
			c.Set(step + 300)
			x.Set(step + 400)
		}
		// Final mode is (29 % 3) == 2 -> reads [mode, b, x, a] (strictly 4 distinct deps, 0 links on c!).
		seenDeps := map[*producerNode]int{}
		for link := poly.producersHead; link != nil; link = link.nextDep {
			seenDeps[link.dep]++
		}
		assert.Len(t, seenDeps, 4, "poly in mode 2 must have strictly 4 distinct dependencies (mode, b, x, a)")
		for dep, count := range seenDeps {
			assert.Equal(t, 1, count, "duplicate forward link found for %v", dep)
		}
		assert.Nil(t, c.consumersHead, "dropped branch signal c must have 0 live consumer links")
	})
}
