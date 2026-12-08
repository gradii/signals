package signals

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/linked_signal_spec.ts
func TestLinkedSignal(t *testing.T) {
	t.Run("should conform to writable signals contract (WithPrev and shorthand)", func(t *testing.T) {
		rt := NewRuntime()
		src := rt.NewSignal("foo")
		firstLetter := rt.NewLinkedSignalWithPrev(src.Get, func(s string, _ *LinkedPrevious[string, string]) string {
			return s[:1]
		})

		firstLetter.Set("a")
		assert.Equal(t, "a", firstLetter.Get())

		firstLetter.Update(func(string) string { return "b" })
		assert.Equal(t, "b", firstLetter.Get())

		readonly := firstLetter.AsReadonly()
		assert.Equal(t, "b", readonly.Get())

		short := rt.NewLinkedSignal(func() string { return src.Get()[:1] })
		short.Set("x")
		assert.Equal(t, "x", short.Get())
		short.Update(func(string) string { return "y" })
		assert.Equal(t, "y", short.Get())
		assert.Equal(t, "y", short.AsReadonly().Get())
	})

	t.Run("should expose initial value calculated from source and reset when source changes", func(t *testing.T) {
		rt := NewRuntime()
		src := rt.NewSignal("foo")
		firstLetter := rt.NewLinkedSignal(func() string { return src.Get()[:1] })

		assert.Equal(t, "f", firstLetter.Get())

		src.Set("bar")
		assert.Equal(t, "b", firstLetter.Get())
	})

	t.Run("should reset overridden state when upstream dependencies change", func(t *testing.T) {
		rt := NewRuntime()
		options := rt.NewSignal([]string{"apple", "banana", "fig"})
		choice := rt.NewLinkedSignal(func() string { return options.Get()[0] })

		assert.Equal(t, "apple", choice.Get())

		choice.Set("banana")
		assert.Equal(t, "banana", choice.Get())

		options.Set([]string{"kiwi", "melon"})
		assert.Equal(t, "kiwi", choice.Get())
	})

	t.Run("should NOT pull upstream if overridden before first Get until source subsequently changes", func(t *testing.T) {
		rt := NewRuntime()
		options := rt.NewSignal([]string{"apple", "banana", "fig"})
		choice := rt.NewLinkedSignal(func() string { return options.Get()[0] })

		choice.Set("banana")
		assert.Equal(t, "banana", choice.Get())

		options.Set([]string{"kiwi", "melon"})
		assert.Equal(t, "kiwi", choice.Get())
	})

	t.Run("should keep manually set value if written AFTER source change before reading", func(t *testing.T) {
		rt := NewRuntime()
		options := rt.NewSignal([]string{"apple", "banana", "fig"})
		choice := rt.NewLinkedSignal(func() string { return options.Get()[0] })

		assert.Equal(t, "apple", choice.Get())

		options.Set([]string{"peach", "kiwi", "melon"})
		choice.Set("kiwi")
		assert.Equal(t, "kiwi", choice.Get())
	})

	t.Run("should provide previous source and value to computation when available", func(t *testing.T) {
		rt := NewRuntime()
		options := rt.NewSignal([]string{"apple", "banana", "fig"})
		var seenPrev []*LinkedPrevious[[]string, string]

		choice := rt.NewLinkedSignalWithPrev(
			options.Get,
			func(opts []string, prev *LinkedPrevious[[]string, string]) string {
				if prev == nil {
					seenPrev = append(seenPrev, nil)
					return opts[0]
				}
				cp := *prev
				seenPrev = append(seenPrev, &cp)
				if slices.Contains(opts, prev.Value) {
					return prev.Value
				}
				return opts[0]
			},
		)

		assert.Equal(t, "apple", choice.Get())
		assert.Len(t, seenPrev, 1)
		assert.Nil(t, seenPrev[0])

		choice.Set("banana")
		assert.Equal(t, "banana", choice.Get())

		options.Set([]string{"fig", "banana", "peach"})
		assert.Equal(t, "banana", choice.Get())
		assert.Len(t, seenPrev, 2)
		assert.Equal(t, []string{"apple", "banana", "fig"}, seenPrev[1].Source)
		assert.Equal(t, "banana", seenPrev[1].Value)

		options.Set([]string{"kiwi", "melon"})
		assert.Equal(t, "kiwi", choice.Get())
		assert.Len(t, seenPrev, 3)
		assert.Equal(t, []string{"fig", "banana", "peach"}, seenPrev[2].Source)
		assert.Equal(t, "banana", seenPrev[2].Value)
	})

	t.Run("should track reactive reads inside computation in addition to source", func(t *testing.T) {
		rt := NewRuntime()
		options := rt.NewSignal([]string{"apple", "banana", "fig"})
		idx := rt.NewSignal(0)

		choice := rt.NewLinkedSignalWithPrev(
			options.Get,
			func(opts []string, _ *LinkedPrevious[[]string, string]) string {
				return opts[idx.Get()]
			},
		)

		assert.Equal(t, "apple", choice.Get())

		idx.Set(2)
		assert.Equal(t, "fig", choice.Get())

		choice.Set("banana")
		assert.Equal(t, "banana", choice.Get())

		idx.Set(1)
		assert.Equal(t, "banana", choice.Get())

		idx.Set(0)
		assert.Equal(t, "apple", choice.Get())
	})

	t.Run("should work with and without live Effect consumers on manual Set and Update", func(t *testing.T) {
		rt := NewRuntime()
		for _, withLiveEffect := range []bool{false, true} {
			var prevSched func(func())
			if withLiveEffect {
				prevSched = rt.SetScheduler(func(func()) {})
			}

			counter := rt.NewSignal(0)
			options := rt.NewSignal([]string{"apple", "banana", "fig"})
			choice := rt.NewLinkedSignal(func() string { return options.Get()[0] })
			assert.Equal(t, "apple", choice.Get())

			var ref *EffectRef
			if withLiveEffect {
				ref = rt.Effect(func() { _ = choice.Get() })
			}

			options.Set([]string{"peach", "kiwi", "melon"})
			counter.Set(1)
			choice.Set("kiwi")
			assert.Equal(t, "kiwi", choice.Get())

			options.Set([]string{"A", "B", "C"})
			counter.Set(2)
			choice.Update(func(prev string) string { return strings.ToLower(prev) })
			assert.Equal(t, "a", choice.Get())

			if ref != nil {
				ref.Destroy()
				rt.SetScheduler(prevSched)
			}
		}
	})

	t.Run("should support custom Equal and DebugName", func(t *testing.T) {
		rt := NewRuntime()
		src := rt.NewSignal(0)
		approx := rt.NewLinkedSignal(
			func() int { return src.Get() },
			LinkedSignalOptions[int]{
				Equal: func(a, b int) bool {
					return math.Abs(float64(a-b)) <= 1
				},
				DebugName: "approx",
			},
		)

		reads := 0
		downstream := rt.NewComputed(func() string {
			reads++
			return fmt.Sprintf("%d:%d", approx.Get(), reads)
		})

		assert.Equal(t, "0:1", downstream.Get())
		assert.Equal(t, "[LinkedSignal (approx): 0]", approx.String())

		src.Set(1)
		assert.Equal(t, "0:1", downstream.Get())

		approx.Set(1)
		assert.Equal(t, "0:1", downstream.Get())

		approx.Set(5)
		assert.Equal(t, "5:2", downstream.Get())
	})

	t.Run("should cache errors, disallow Update while errored, allow Set override, and pass nil prev after error", func(t *testing.T) {
		rt := NewRuntime()
		shouldFail := rt.NewSignal(true)
		src := rt.NewSignal("apple")
		var seenPrev []*LinkedPrevious[string, string]

		linked := rt.NewLinkedSignalWithPrev(
			func() string {
				if shouldFail.Get() {
					panic("source failed")
				}
				return src.Get()
			},
			func(s string, prev *LinkedPrevious[string, string]) string {
				if prev == nil {
					seenPrev = append(seenPrev, nil)
				} else {
					cp := *prev
					seenPrev = append(seenPrev, &cp)
				}
				return strings.ToUpper(s)
			},
		)

		assert.PanicsWithValue(t, "source failed", func() { _ = linked.Get() })
		assert.PanicsWithValue(t, "source failed", func() {
			linked.Update(func(v string) string { return v + "!" })
		})

		// Recovery via upstream change -> prev must be nil because previous attempt errored!
		shouldFail.Set(false)
		assert.Equal(t, "APPLE", linked.Get())
		assert.Len(t, seenPrev, 1)
		assert.Nil(t, seenPrev[0])

		// Enter error state again, then recover via manual Set override!
		shouldFail.Set(true)
		assert.PanicsWithValue(t, "source failed", func() { _ = linked.Get() })

		linked.Set("MANUAL")
		assert.Equal(t, "MANUAL", linked.Get())

		// Next upstream recovery sees MANUAL as prev.Value AND "apple" as prev.Source!
		shouldFail.Set(false)
		src.Set("pear")
		assert.Equal(t, "PEAR", linked.Get())
		assert.Len(t, seenPrev, 2)
		assert.NotNil(t, seenPrev[1])
		assert.Equal(t, "apple", seenPrev[1].Source)
		assert.Equal(t, "MANUAL", seenPrev[1].Value)
	})

	t.Run("should disallow writing to other signals inside source or computation", func(t *testing.T) {
		rt := NewRuntime()
		ext := rt.NewSignal(0)
		bad := rt.NewLinkedSignal(func() int {
			ext.Set(99)
			return 1
		})
		assert.Panics(t, func() { _ = bad.Get() })
		assert.Equal(t, 0, ext.Get())
	})

	t.Run("should support custom Set interceptor routing writes or calling rawSet", func(t *testing.T) {
		rt := NewRuntime()
		celsius := rt.NewSignal(0.0)
		fahrenheit := rt.NewLinkedSignal(
			func() float64 { return celsius.Get()*1.8 + 32 },
			LinkedSignalOptions[float64]{
				Set: func(newF float64, rawSet func(float64)) {
					if newF < -459.67 {
						rawSet(-459.67)
						return
					}
					celsius.Set((newF - 32) / 1.8)
				},
			},
		)

		assert.InDelta(t, 32.0, fahrenheit.Get(), 1e-6)

		fahrenheit.Set(212.0)
		assert.InDelta(t, 100.0, celsius.Get(), 1e-6)
		assert.InDelta(t, 212.0, fahrenheit.Get(), 1e-6)

		fahrenheit.Update(func(f float64) float64 { return f - 180.0 })
		assert.InDelta(t, 0.0, celsius.Get(), 1e-6)
		assert.InDelta(t, 32.0, fahrenheit.Get(), 1e-6)

		// Clamped local override via rawSet
		fahrenheit.Set(-1000.0)
		assert.InDelta(t, -459.67, fahrenheit.Get(), 1e-6)
		assert.InDelta(t, 0.0, celsius.Get(), 1e-6)
	})

	t.Run("should bump version on consecutive panics so recovering consumers observe updated error", func(t *testing.T) {
		rt := NewRuntime()
		step := rt.NewSignal(1)
		failing := rt.NewLinkedSignal(func() int {
			panic(fmt.Sprintf("linked-err-%d", step.Get()))
		})

		var seen []string
		ref := rt.Effect(func() {
			defer func() {
				if rec := recover(); rec != nil {
					seen = append(seen, fmt.Sprint(rec))
				}
			}()
			_ = failing.Get()
		})
		defer ref.Destroy()

		assert.Equal(t, []string{"linked-err-1"}, seen)

		step.Set(2)
		assert.Equal(t, []string{"linked-err-1", "linked-err-2"}, seen)
	})

	t.Run("passes nil prev when initial source panicked even if manually overridden via Set before first valid source", func(t *testing.T) {
		rt := NewRuntime()
		type cfg struct{ host string }
		ready := rt.NewSignal(false)
		var gotNonNilPrev bool

		ls := rt.NewLinkedSignalWithPrev(
			func() *cfg {
				if !ready.Get() {
					panic("not ready")
				}
				return &cfg{host: "prod"}
			},
			func(c *cfg, prev *LinkedPrevious[*cfg, string]) string {
				if prev != nil {
					gotNonNilPrev = true
					// Would nil-deref if a zero *cfg were fabricated into prev.Source!
					return prev.Source.host + "->" + c.host
				}
				return c.host
			},
		)

		// Override manually while initial source panics (no valid source has ever existed).
		ls.Set("manual-boot")
		assert.Equal(t, "manual-boot", ls.Get())

		// Now source succeeds for the first time: prev MUST be nil because no prior Source ever existed!
		ready.Set(true)
		assert.Equal(t, "prod", ls.Get())
		assert.False(t, gotNonNilPrev)
	})

	t.Run("custom Set interceptor runs untracked so caller Effect does not subscribe to helper signals", func(t *testing.T) {
		rt := NewRuntime()
		base := rt.NewSignal(0)
		offset := rt.NewSignal(10)
		ls := rt.NewLinkedSignal(
			func() int { return base.Get() },
			LinkedSignalOptions[int]{
				Set: func(v int, rawSet func(int)) {
					assert.Panics(t, func() { rt.OnCleanup(func() {}) })
					rawSet(v + offset.Get())
				},
			},
		)

		trigger := rt.NewSignal(1)
		effectRuns := 0
		ref := rt.Effect(func() {
			effectRuns++
			ls.Set(trigger.Get())
		})
		defer ref.Destroy()
		assert.Equal(t, 1, effectRuns)
		assert.Equal(t, 11, ls.Get())

		// Changing offset read inside customSet must NOT re-trigger the caller Effect!
		offset.Set(100)
		assert.Equal(t, 1, effectRuns)
	})

	t.Run("LinkedSignal.Update untracks self-read while tracking external signals read inside updater", func(t *testing.T) {
		rt := NewRuntime()
		src := rt.NewSignal("s2")
		ls := rt.NewLinkedSignal(func() string {
			return "val:" + src.Get()
		})

		suffix := rt.NewSignal("!")
		runs := 0
		ref := rt.Effect(func() {
			runs++
			ls.Update(func(cur string) string {
				return cur + suffix.Get()
			})
		})
		defer ref.Destroy()
		assert.Equal(t, 1, runs)
		assert.Equal(t, "val:s2!", ls.Get())

		ls.Set("override")
		assert.Equal(t, 1, runs)

		suffix.Set("?")
		assert.Equal(t, 2, runs)
		assert.Equal(t, "override?", ls.Get())
	})
}
