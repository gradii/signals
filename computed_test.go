package signals

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/computed_spec.ts
func TestComputed(t *testing.T) {
	t.Run("should create computed and cache until dependency changes", func(t *testing.T) {
		rt := NewRuntime()
		counter := rt.NewSignal(0)

		computedRunCount := 0
		double := rt.NewComputed(func() string {
			computedRunCount++
			return fmt.Sprintf("%d:%d", counter.Get()*2, computedRunCount)
		})

		assert.Equal(t, "0:1", double.Get())

		counter.Set(1)
		assert.Equal(t, "2:2", double.Get())
		assert.Equal(t, "2:2", double.Get())

		counter.Set(2)
		assert.Equal(t, "4:3", double.Get())
		assert.Equal(t, "4:3", double.Get())
	})

	t.Run("should be purely lazy and not evaluate until first Get", func(t *testing.T) {
		rt := NewRuntime()
		counter := rt.NewSignal(0)
		runs := 0
		double := rt.NewComputed(func() int {
			runs++
			return counter.Get() * 2
		})

		assert.Equal(t, 0, runs)
		counter.Set(5)
		assert.Equal(t, 0, runs)
		assert.Equal(t, 10, double.Get())
		assert.Equal(t, 1, runs)
	})

	t.Run("should not re-compute if there are no dependencies", func(t *testing.T) {
		rt := NewRuntime()
		tick := 0
		c := rt.NewComputed(func() int {
			tick++
			return tick
		})

		assert.Equal(t, 1, c.Get())
		assert.Equal(t, 1, c.Get())
	})

	t.Run("should not re-compute if dependency is a primitive signal and value did not change", func(t *testing.T) {
		rt := NewRuntime()
		counter := rt.NewSignal(0)

		computedRunCount := 0
		double := rt.NewComputed(func() string {
			computedRunCount++
			return fmt.Sprintf("%d:%d", counter.Get()*2, computedRunCount)
		})

		assert.Equal(t, "0:1", double.Get())

		counter.Set(0)
		assert.Equal(t, "0:1", double.Get())
	})

	t.Run("should chain computed", func(t *testing.T) {
		rt := NewRuntime()
		name := rt.NewSignal("abc")
		reverse := rt.NewComputed(func() string {
			runes := []rune(name.Get())
			for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
				runes[i], runes[j] = runes[j], runes[i]
			}
			return string(runes)
		})
		upper := rt.NewComputed(func() string {
			return strings.ToUpper(reverse.Get())
		})

		assert.Equal(t, "CBA", upper.Get())

		name.Set("foo")
		assert.Equal(t, "OOF", upper.Get())
	})

	t.Run("should evaluate computed only when subscribing computed is evaluated", func(t *testing.T) {
		rt := NewRuntime()
		name := rt.NewSignal("john")
		age := rt.NewSignal(0)
		show := rt.NewSignal(true)

		computeCount := 0
		displayName := rt.NewComputed(func() string {
			computeCount++
			return fmt.Sprintf("%s:%d", name.Get(), computeCount)
		})
		label := rt.NewComputed(func() string {
			if show.Get() {
				return fmt.Sprintf("%s aged %d", displayName.Get(), age.Get())
			}
			return "anonymous"
		})

		assert.Equal(t, "john:1 aged 0", label.Get())

		age.Set(1)
		assert.Equal(t, "john:1 aged 1", label.Get())

		show.Set(false)
		assert.Equal(t, "anonymous", label.Get())

		name.Set("bob")
		assert.Equal(t, "anonymous", label.Get())
		assert.Equal(t, 1, computeCount)

		age.Set(2)
		assert.Equal(t, "anonymous", label.Get())

		show.Set(true)
		assert.Equal(t, "bob:2 aged 2", label.Get())
		assert.Equal(t, 2, computeCount)
	})

	t.Run("should detect simple computation cycles", func(t *testing.T) {
		rt := NewRuntime()
		var a *Computed[int]
		a = rt.NewComputed(func() int { return a.Get() })

		assert.PanicsWithValue(t, "signals: Detected cycle in computations.", func() {
			_ = a.Get()
		})
	})

	t.Run("should detect deep computation cycles", func(t *testing.T) {
		rt := NewRuntime()
		var a, b, c, d *Computed[int]
		a = rt.NewComputed(func() int { return b.Get() })
		b = rt.NewComputed(func() int { return c.Get() })
		c = rt.NewComputed(func() int { return d.Get() })
		d = rt.NewComputed(func() int { return a.Get() })

		assert.PanicsWithValue(t, "signals: Detected cycle in computations.", func() {
			_ = a.Get()
		})
	})

	t.Run("should not allow a computed signal to become dirty while an upstream computation is running", func(t *testing.T) {
		rt := NewRuntime()
		s := rt.NewSignal(0)
		var c *Computed[string]
		d := rt.NewComputed(func() int {
			val := s.Get()
			if val > 0 {
				s.Set(10)
			}
			return val
		})
		c = rt.NewComputed(func() string {
			if d.Get() > 0 {
				return "nonzero"
			}
			return "zero"
		})

		assert.Equal(t, "zero", c.Get())
		s.Set(1)
		assert.Panics(t, func() {
			_ = c.Get()
		})
	})

	t.Run("should allow signal creation within computed, but disallow writes to signals", func(t *testing.T) {
		rt := NewRuntime()
		create := rt.NewComputed(func() int {
			local := rt.NewSignal(1)
			return local.Get()
		})
		assert.Equal(t, 1, create.Get())

		source := rt.NewSignal(0)
		illegalWrite := rt.NewComputed(func() int {
			source.Set(1)
			return 42
		})
		assert.Panics(t, func() {
			_ = illegalWrite.Get()
		})
		assert.Equal(t, 0, source.Get())

		illegalUpdate := rt.NewComputed(func() int {
			source.Update(func(v int) int { return v + 1 })
			return 42
		})
		assert.Panics(t, func() {
			_ = illegalUpdate.Get()
		})
		assert.Equal(t, 0, source.Get())
	})

	t.Run("should not mark dirty computed signals that are dirty already", func(t *testing.T) {
		rt := NewRuntime()
		scheduleCount := 0
		prev := rt.SetScheduler(func(_ func()) {
			scheduleCount++
		})
		defer rt.SetScheduler(prev)

		source := rt.NewSignal("a")
		derived := rt.NewComputed(func() string { return strings.ToUpper(source.Get()) })

		var log string
		w := rt.CreateWatch(
			func() { log += derived.Get() },
			func(_ *Watch) { scheduleCount++ },
			false,
		)
		defer w.Destroy()
		w.Run()
		assert.Equal(t, "A", log)
		assert.Equal(t, 0, scheduleCount)

		source.Set("b")
		assert.Equal(t, 1, scheduleCount)

		// Already dirty -> short-circuits without re-notifying w.
		source.Set("c")
		assert.Equal(t, 1, scheduleCount)

		w.Run()
		assert.Equal(t, "AC", log)

		source.Set("d")
		assert.Equal(t, 2, scheduleCount)
	})

	t.Run("should accept custom equality function and preserve old value when considered equal", func(t *testing.T) {
		rt := NewRuntime()
		counter := rt.NewSignal(0)
		isApproximateEqual := func(a, b int) bool {
			return math.Abs(float64(a-b)) <= 1
		}

		lessPrecise := rt.NewComputed(func() int { return counter.Get() }, SignalOptions[int]{
			Equal: isApproximateEqual,
		})
		derivedRuns := 0
		derived := rt.NewComputed(func() string {
			derivedRuns++
			return fmt.Sprintf("%d:%d", lessPrecise.Get(), derivedRuns)
		})

		assert.Equal(t, "0:1", derived.Get())

		counter.Set(1)
		assert.Equal(t, "0:1", derived.Get())

		counter.Set(2)
		assert.Equal(t, "2:2", derived.Get())

		counter.Set(3)
		assert.Equal(t, "2:2", derived.Get())

		counter.Set(4)
		assert.Equal(t, "4:3", derived.Get())
	})

	t.Run("should format String() with DebugName", func(t *testing.T) {
		rt := NewRuntime()
		s := rt.NewSignal(1)
		d1 := rt.NewComputed(func() int { return s.Get() * 2 })
		assert.Equal(t, "[Computed: 2]", d1.String())

		d2 := rt.NewComputed(func() int { return s.Get() * 2 }, SignalOptions[int]{DebugName: "double"})
		assert.Equal(t, "double", d2.debugName)
		assert.Equal(t, "[Computed (double): 2]", d2.String())
	})

	t.Run("should cache exceptions thrown during computed evaluation until dependency changes", func(t *testing.T) {
		rt := NewRuntime()
		toggle := rt.NewSignal(false)
		val := rt.NewSignal("KO")
		runs := 0
		c := rt.NewComputed(func() string {
			runs++
			if !toggle.Get() {
				panic(val.Get())
			}
			return "OK"
		})

		assert.PanicsWithValue(t, "KO", func() { _ = c.Get() })
		assert.Equal(t, 1, runs)

		// Cached panic re-thrown without re-running computation!
		assert.PanicsWithValue(t, "KO", func() { _ = c.Get() })
		assert.Equal(t, 1, runs)

		val.Set("KO2")
		assert.PanicsWithValue(t, "KO2", func() { _ = c.Get() })
		assert.Equal(t, 2, runs)

		toggle.Set(true)
		assert.Equal(t, "OK", c.Get())
		assert.Equal(t, 3, runs)
	})

	t.Run("should update dependencies of computed when dependencies throw", func(t *testing.T) {
		rt := NewRuntime()
		ok := rt.NewSignal(false)
		dep := rt.NewComputed(func() string {
			if !ok.Get() {
				panic("KO")
			}
			return "OK"
		})
		c := rt.NewComputed(func() string { return dep.Get() })

		assert.PanicsWithValue(t, "KO", func() { _ = c.Get() })

		ok.Set(true)
		assert.Equal(t, "OK", c.Get())

		ok.Set(false)
		assert.PanicsWithValue(t, "KO", func() { _ = c.Get() })
	})

	t.Run("should not track dependencies read inside Equal function", func(t *testing.T) {
		rt := NewRuntime()
		value := rt.NewSignal(1)
		equalEpsilon := rt.NewSignal(1)

		symbolRuns := 0
		symbol := rt.NewComputed(func() int {
			symbolRuns++
			return value.Get()
		}, SignalOptions[int]{
			Equal: func(a, b int) bool {
				return math.Abs(float64(a-b)) <= float64(equalEpsilon.Get())
			},
		})

		downstreamRuns := 0
		downstream := rt.NewComputed(func() int {
			downstreamRuns++
			return symbol.Get()
		})

		assert.Equal(t, 1, downstream.Get())
		assert.Equal(t, 1, symbolRuns)
		assert.Equal(t, 1, downstreamRuns)

		value.Set(2)
		assert.Equal(t, 1, downstream.Get())
		assert.Equal(t, 2, symbolRuns)
		assert.Equal(t, 1, downstreamRuns)

		equalEpsilon.Set(0)
		assert.Equal(t, 1, downstream.Get())
		assert.Equal(t, 2, symbolRuns)
		assert.Equal(t, 1, downstreamRuns)

		value.Set(3)
		assert.Equal(t, 3, downstream.Get())
		assert.Equal(t, 3, symbolRuns)
		assert.Equal(t, 2, downstreamRuns)
	})

	t.Run("should cache error thrown by Equal and recover when upstream changes", func(t *testing.T) {
		rt := NewRuntime()
		shouldThrow := true
		source := rt.NewSignal(0)
		Flip := rt.NewComputed(func() int { return source.Get() }, SignalOptions[int]{
			Equal: func(_, _ int) bool {
				if shouldThrow {
					panic("equal error")
				}
				return false
			},
		})

		assert.Equal(t, 0, Flip.Get())

		source.Set(1)
		assert.PanicsWithValue(t, "equal error", func() { _ = Flip.Get() })
		assert.PanicsWithValue(t, "equal error", func() { _ = Flip.Get() })

		shouldThrow = false
		source.Set(2)
		assert.Equal(t, 2, Flip.Get())
	})

	t.Run("should bump version on consecutive panics so recovering downstream Computed and Effect observe new error", func(t *testing.T) {
		rt := NewRuntime()
		code := rt.NewSignal(1)
		failing := rt.NewComputed(func() int {
			panic(fmt.Sprintf("err-%d", code.Get()))
		})

		recoverComp := rt.NewComputed(func() (msg string) {
			defer func() {
				if rec := recover(); rec != nil {
					msg = fmt.Sprint(rec)
				}
			}()
			_ = failing.Get()
			return "ok"
		})

		var effectSeen []string
		ref := rt.Effect(func() {
			defer func() {
				if rec := recover(); rec != nil {
					effectSeen = append(effectSeen, fmt.Sprint(rec))
				}
			}()
			_ = failing.Get()
		})
		defer ref.Destroy()

		assert.Equal(t, "err-1", recoverComp.Get())
		assert.Equal(t, []string{"err-1"}, effectSeen)

		code.Set(2)
		assert.Equal(t, "err-2", recoverComp.Get())
		assert.Equal(t, []string{"err-1", "err-2"}, effectSeen)
	})

	t.Run("recovers cleanly when a conditional 2-node cycle is broken by an upstream signal", func(t *testing.T) {
		rt := NewRuntime()
		// 1. Cycle from initial UNSET state recovers both a and b.
		cyclic := rt.NewSignal(true)
		var a, b *Computed[int]
		a = rt.NewComputed(func() int {
			if cyclic.Get() {
				return b.Get()
			}
			return 1
		})
		b = rt.NewComputed(func() int {
			return a.Get() + 1
		})

		assert.PanicsWithValue(t, "signals: Detected cycle in computations.", func() {
			_ = a.Get()
		})

		cyclic.Set(false)
		assert.Equal(t, 1, a.Get())
		assert.Equal(t, 2, b.Get(), "intermediate node b must recover cleanly once cycle is broken")

		// 2. Cycle introduced AFTER nodes already cached stateValue must:
		//    - keep panicking on repeated reads while cyclic (never silently returning stale 1/2),
		//    - track recovering downstream Computed dependencies,
		//    - and push-notify Live Effects without dirty-firewall wedging once broken!
		recoveringDownstream := rt.NewComputed(func() (res int) {
			defer func() {
				if recover() != nil {
					res = -999
				}
			}()
			return a.Get() * 10
		})
		assert.Equal(t, 10, recoveringDownstream.Get())

		var liveObserved []string
		ref := rt.Effect(func() {
			defer func() {
				if rec := recover(); rec != nil {
					liveObserved = append(liveObserved, fmt.Sprint(rec))
				}
			}()
			liveObserved = append(liveObserved, fmt.Sprintf("b=%d", b.Get()))
		})
		defer ref.Destroy()
		assert.Equal(t, []string{"b=2"}, liveObserved)

		// Introduce cycle after valid values exist!
		cyclic.Set(true)
		assert.Equal(t, []string{"b=2", "signals: Detected cycle in computations."}, liveObserved)
		assert.Equal(t, -999, recoveringDownstream.Get())

		// Repeated reads while still cyclic MUST continue panicking (never returning stale 1 or 2).
		assert.PanicsWithValue(t, "signals: Detected cycle in computations.", func() { _ = a.Get() })
		assert.PanicsWithValue(t, "signals: Detected cycle in computations.", func() { _ = a.Get() })
		assert.PanicsWithValue(t, "signals: Detected cycle in computations.", func() { _ = b.Get() })
		assert.PanicsWithValue(t, "signals: Detected cycle in computations.", func() { _ = b.Get() })

		// Break cycle again: Live Effect and recovering downstream Computed MUST both recover!
		cyclic.Set(false)
		assert.Equal(t, []string{"b=2", "signals: Detected cycle in computations.", "b=2"}, liveObserved)
		assert.Equal(t, 10, recoveringDownstream.Get())
		assert.Equal(t, 1, a.Get())
		assert.Equal(t, 2, b.Get())
	})

	t.Run("restores node state cleanly if CrossGoroutineError escapes recomputeValue", func(t *testing.T) {
		rt := NewRuntime()
		failCross := rt.NewSignal(false)
		valSig := rt.NewSignal(42)
		comp := rt.NewComputed(func() int {
			if failCross.Get() {
				panic(&CrossGoroutineError{Op: "Signal.Get", OwnerGID: 1, CurrentGID: 2})
			}
			return valSig.Get()
		})
		linked := rt.NewLinkedSignal(func() int {
			if failCross.Get() {
				panic(&CrossGoroutineError{Op: "Signal.Get", OwnerGID: 1, CurrentGID: 2})
			}
			return valSig.Get() + 100
		})
		mid := rt.NewComputed(func() int { return comp.Get() + 1 })

		// Populate stateValue first so oldState == stateValue is exercised too!
		assert.Equal(t, 42, comp.Get())
		assert.Equal(t, 43, mid.Get())
		assert.Equal(t, 142, linked.Get())

		var liveSeen []int
		ref := rt.Effect(func() {
			defer func() { _ = recover() }()
			liveSeen = append(liveSeen, mid.Get())
		})
		defer ref.Destroy()
		assert.Equal(t, []int{43}, liveSeen)

		// Synchronous Flush polls mid -> comp inside Watch.Run and lets fatal CrossGoroutineError escape!
		assert.Panics(t, func() { failCross.Set(true) })
		// Repeated reads while failCross is still true MUST keep panicking (never returning stale 42/142)!
		assert.Panics(t, func() { _ = comp.Get() })
		assert.Panics(t, func() { _ = comp.Get() })
		assert.Panics(t, func() { _ = mid.Get() })
		assert.Panics(t, func() { _ = linked.Get() })
		assert.Panics(t, func() { _ = linked.Get() })

		// After error condition clears, nodes and Live Effect must recover without dirty-firewall wedging!
		valSig.Set(50)
		failCross.Set(false)
		assert.Equal(t, 50, comp.Get())
		assert.Equal(t, 51, mid.Get())
		assert.Equal(t, 150, linked.Get())
		assert.Equal(t, []int{43, 51}, liveSeen)
	})

	t.Run("same-epoch Effect attached after cycle panic recovers when cycle breaks, and unrelated writes preserve LinkedSignal override", func(t *testing.T) {
		rt := NewRuntime()
		// 1. Reading a cyclic Computed first and attaching an Effect in the same graphEpoch must still wire live links.
		s := rt.NewSignal(true)
		var a, b *Computed[int]
		a = rt.NewComputed(func() int {
			if !s.Get() {
				return 42
			}
			return b.Get() + 1
		})
		b = rt.NewComputed(func() int {
			return a.Get() * 2
		})

		assert.PanicsWithValue(t, cyclePanicMsg, func() { _ = a.Get() })

		var seen []int
		eff := rt.Effect(func() {
			defer func() { _ = recover() }()
			seen = append(seen, b.Get())
		})
		defer eff.Destroy()
		assert.Empty(t, seen)

		s.Set(false)
		assert.Equal(t, []int{84}, seen, "Effect attached to cycle-errored Computed in same epoch must fire when cycle breaks")

		// 2. Unrelated signal writes must not bump version of an already cycle-errored Computed and wipe LinkedSignal.Set override.
		cyc := rt.NewSignal(true)
		unrelated := rt.NewSignal(0)
		var ca *Computed[int]
		var ls *LinkedSignal[int]
		ca = rt.NewComputed(func() int {
			if !cyc.Get() {
				return 5
			}
			return ls.Get() + 1
		})
		ls = rt.NewLinkedSignal(func() int {
			return ca.Get() * 10
		})

		ls.Set(999)
		assert.Equal(t, 999, ls.Get())

		unrelated.Set(1)
		assert.Equal(t, 999, ls.Get(), "unrelated signal write must not wipe LinkedSignal manual override")

		cyc.Set(false)
		assert.Equal(t, 50, ls.Get(), "actual upstream signal change breaking cycle resets LinkedSignal normally")

		// 3. Also exercise LinkedSignal <-> LinkedSignal cycle so linked_signal.go's own wasCycleErrored branch is covered.
		cyc2 := rt.NewSignal(true)
		unrelated2 := rt.NewSignal(0)
		var lsA, lsB *LinkedSignal[int]
		lsA = rt.NewLinkedSignal(func() int {
			if !cyc2.Get() {
				return 7
			}
			return lsB.Get() + 1
		})
		lsB = rt.NewLinkedSignalWithPrev(
			lsA.Get,
			func(src int, _ *LinkedPrevious[int, int]) int {
				return src * 10
			},
		)

		lsB.Set(777)
		assert.Equal(t, 777, lsB.Get())
		unrelated2.Set(1)
		assert.Equal(t, 777, lsB.Get(), "unrelated signal write must not bump cycle-errored LinkedSignal version and wipe lsB override")
		cyc2.Set(false)
		assert.Equal(t, 70, lsB.Get())
	})
}
