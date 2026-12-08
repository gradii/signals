package signals

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/signal_spec.ts + steady-state 0-alloc Vec3 pipeline tests.
func TestSignals(t *testing.T) {
	t.Run("should be a getter which reflects the set value", func(t *testing.T) {
		rt := NewRuntime()
		state := rt.NewSignal(false)
		assert.False(t, state.Get())
		state.Set(true)
		assert.True(t, state.Get())
	})

	t.Run("should accept update function to set new value based on the previous one", func(t *testing.T) {
		rt := NewRuntime()
		counter := rt.NewSignal(0)
		assert.Equal(t, 0, counter.Get())

		counter.Update(func(c int) int { return c + 1 })
		assert.Equal(t, 1, counter.Get())
	})

	t.Run("should not update signal when new value is equal to the previous one", func(t *testing.T) {
		rt := NewRuntime()
		state := rt.NewSignal("aaa", SignalOptions[string]{
			Equal: func(a, b string) bool { return len(a) == len(b) },
		})
		assert.Equal(t, "aaa", state.Get())

		state.Set("bbb")
		assert.Equal(t, "aaa", state.Get())

		state.Update(func(_ string) string { return "ccc" })
		assert.Equal(t, "aaa", state.Get())

		state.Set("dddd")
		assert.Equal(t, "dddd", state.Get())
	})

	t.Run("should not propagate change when the new signal value is equal to the previous one", func(t *testing.T) {
		rt := NewRuntime()
		state := rt.NewSignal("aaa", SignalOptions[string]{
			Equal: func(a, b string) bool { return len(a) == len(b) },
		})
		upper := rt.NewComputed(func() string { return strings.ToUpper(state.Get()) })

		assert.Equal(t, "AAA", upper.Get())

		state.Set("bbb")
		assert.Equal(t, "AAA", upper.Get())

		state.Update(func(_ string) string { return "ccc" })
		assert.Equal(t, "AAA", upper.Get())

		state.Set("dddd")
		assert.Equal(t, "DDDD", upper.Get())
	})

	t.Run("should consider objects non-equal with custom reference-like false Equal", func(t *testing.T) {
		rt := NewRuntime()
		type box struct{ v int }
		state := rt.NewSignal(box{1}, SignalOptions[box]{
			Equal: func(_, _ box) bool { return false },
		})
		computeCount := 0
		derived := rt.NewComputed(func() string {
			computeCount++
			return fmt.Sprintf("%d:%d", state.Get().v, computeCount)
		})

		assert.Equal(t, "1:1", derived.Get())

		state.Set(box{1})
		assert.Equal(t, "1:2", derived.Get())
	})

	t.Run("should allow converting writable signals to their readonly counterpart", func(t *testing.T) {
		rt := NewRuntime()
		counter := rt.NewSignal(0)
		readOnly := counter.AsReadonly()

		assert.Equal(t, 0, readOnly.Get())

		counter.Set(1)
		assert.Equal(t, 1, readOnly.Get())
	})

	t.Run("should format String() with and without DebugName", func(t *testing.T) {
		rt := NewRuntime()
		s1 := rt.NewSignal(false)
		assert.Equal(t, "[Signal: false]", s1.String())

		s2 := rt.NewSignal(false, SignalOptions[bool]{DebugName: "state"})
		assert.Equal(t, "state", s2.debugName)
		assert.Equal(t, "[Signal (state): false]", s2.String())
		assert.Equal(t, "[Signal (state): false]", s2.AsReadonly().String())
	})

	t.Run("epoch fast-path skips polling non-live computeds when no signals have been written", func(t *testing.T) {
		rt := NewRuntime()
		source := rt.NewSignal(0)
		evenCalls := 0
		even := rt.NewComputed(func() bool {
			evenCalls++
			return source.Get()%2 == 0
		})
		indirection := rt.NewComputed(func() bool { return even.Get() })

		assert.True(t, indirection.Get())
		assert.Equal(t, 1, evenCalls)

		// Bump version directly without incrementing epoch: indirection must skip polling!
		source.version++
		assert.True(t, indirection.Get())
		assert.Equal(t, 1, evenCalls)

		// Now write to another signal so epoch advances -> indirection polls and sees version change.
		other := rt.NewSignal(0)
		other.Set(1)
		assert.True(t, indirection.Get())
		assert.Equal(t, 2, evenCalls)
	})

	t.Run("struct and array containing interface with uncomparable slice payload do not panic", func(t *testing.T) {
		rt := NewRuntime()
		type Box struct {
			Label string
			Data  any
		}
		s := rt.NewSignal(Box{Label: "init", Data: []int{1, 2}})
		updates := 0
		c := rt.NewComputed(func() [2]any {
			updates++
			b := s.Get()
			return [2]any{b.Label, b.Data}
		})
		assert.Equal(t, "init", c.Get()[0])
		assert.Equal(t, 1, updates)

		assert.NotPanics(t, func() {
			s.Set(Box{Label: "init", Data: []int{1, 2}})
		})
		_ = c.Get()
		assert.Equal(t, 1, updates)

		s.Set(Box{Label: "next", Data: []int{1, 2, 3}})
		assert.Equal(t, "next", c.Get()[0])
		assert.Equal(t, 2, updates)
	})

	t.Run("steady-state Vec3 Signal -> Computed -> Effect pipeline allocates 0 B/op and 0 allocs/op", func(t *testing.T) {
		rt := NewRuntime()
		type Vec3 struct {
			X, Y, Z float64
		}

		pos := rt.NewSignal(Vec3{1, 2, 3})
		scaled := rt.NewComputed(func() Vec3 {
			p := pos.Get()
			return Vec3{p.X * 2, p.Y * 2, p.Z * 2}
		})
		var rendered Vec3
		ref := rt.Effect(func() {
			rendered = scaled.Get()
		})
		defer ref.Destroy()
		assert.Equal(t, Vec3{2, 4, 6}, rendered)

		// Warm up 1 update so double-buffered effectSpare slice is initialized.
		pos.Set(Vec3{2, 3, 4})
		assert.Equal(t, Vec3{4, 6, 8}, rendered)

		step := 10.0
		allocs := testing.AllocsPerRun(500, func() {
			step += 1.0
			pos.Set(Vec3{step, step + 1, step + 2})
		})
		assert.Equal(t, 0.0, allocs, "steady-state Vec3 reactive pipeline must be 0 allocs/op")
		assert.Equal(t, Vec3{step * 2, (step + 1) * 2, (step + 2) * 2}, rendered)
	})

	t.Run("treats float32 and float64 NaN (including defined float types and boxed any) as equal to NaN", func(t *testing.T) {
		rt := NewRuntime()
		type Celsius float64
		type Float32Alias float32

		f64 := rt.NewSignal(math.NaN())
		f32 := rt.NewSignal(float32(math.NaN()))
		cel := rt.NewSignal(Celsius(math.NaN()))
		f32Alias := rt.NewSignal(Float32Alias(math.NaN()))
		boxed := rt.NewSignal[any](Celsius(math.NaN()))
		runs := 0
		ref := rt.Effect(func() {
			_ = f64.Get()
			_ = f32.Get()
			_ = cel.Get()
			_ = f32Alias.Get()
			_ = boxed.Get()
			runs++
		})
		defer ref.Destroy()
		assert.Equal(t, 1, runs)

		f64.Set(math.NaN())
		f32.Set(float32(math.NaN()))
		cel.Set(Celsius(math.NaN()))
		f32Alias.Set(Float32Alias(math.NaN()))
		boxed.Set(Celsius(math.NaN()))
		assert.Equal(t, 1, runs, "setting NaN over NaN must not notify downstream effects")

		allocs := testing.AllocsPerRun(200, func() {
			f64.Set(math.NaN())
			cel.Set(Celsius(math.NaN()))
		})
		assert.Equal(t, 0.0, allocs, "NaN equality check must remain 0 allocs/op")
	})

	t.Run("custom EqualFn is isolated while Update untracks self-read yet tracks external signals (aligned with Angular)", func(t *testing.T) {
		rt := NewRuntime()
		tol := rt.NewSignal(5)
		delta := rt.NewSignal(1)
		s := rt.NewSignal(10, SignalOptions[int]{
			Equal: func(a, b int) bool {
				_ = tol.Get()
				assert.Panics(t, func() { rt.OnCleanup(func() {}) })
				return a == b
			},
		})

		effectRuns := 0
		cleanups := 0
		ref := rt.Effect(func() {
			effectRuns++
			s.Update(func(cur int) int {
				rt.OnCleanup(func() { cleanups++ })
				return cur + delta.Get()
			})
		})
		assert.Equal(t, 1, effectRuns)
		assert.Equal(t, 11, s.Get())

		// Mutating tol read inside EqualFn must NOT re-trigger caller Effect.
		tol.Set(10)
		assert.Equal(t, 1, effectRuns)

		// Mutating s directly must NOT re-trigger Effect (self-read of s inside Update was untracked!).
		s.Set(100)
		assert.Equal(t, 1, effectRuns)

		// Mutating delta read inside updater MUST re-trigger caller Effect (aligned with Angular signalUpdateFn)!
		delta.Set(5)
		assert.Equal(t, 2, effectRuns)
		assert.Equal(t, 105, s.Get())
		assert.Equal(t, 1, cleanups)

		ref.Destroy()
		assert.Equal(t, 2, cleanups)
	})

	t.Run("zero-value Stringer safety and String() reactive isolation", func(t *testing.T) {
		var zeroRO ReadonlySignal[int]
		var zeroLS LinkedSignal[int]
		var zeroSig Signal[int]
		var zeroComp Computed[int]
		var nilSig *Signal[int]
		var nilComp *Computed[int]
		var nilLS *LinkedSignal[int]

		assert.Equal(t, "[ReadonlySignal: <nil>]", fmt.Sprint(zeroRO))
		assert.Equal(t, "[LinkedSignal: <nil>]", fmt.Sprint(&zeroLS))
		assert.Equal(t, "[Signal: <nil>]", fmt.Sprint(&zeroSig))
		assert.Equal(t, "[Computed: <nil>]", fmt.Sprint(&zeroComp))
		assert.Equal(t, "[Signal: <nil>]", fmt.Sprint(nilSig))
		assert.Equal(t, "[Computed: <nil>]", fmt.Sprint(nilComp))
		assert.Equal(t, "[LinkedSignal: <nil>]", fmt.Sprint(nilLS))

		rt := NewRuntime()
		inner := rt.NewSignal(7)
		outerSig := rt.NewSignal(inner.AsReadonly())
		outerComp := rt.NewComputed(func() ReadonlySignal[int] { return inner.AsReadonly() })
		outerLS := rt.NewLinkedSignal(func() ReadonlySignal[int] { return inner.AsReadonly() })

		trigger := rt.NewSignal(0)
		runs := 0
		ref := rt.Effect(func() {
			_ = trigger.Get()
			runs++
			_ = outerSig.String()
			_ = outerComp.String()
			_ = outerLS.String()
		})
		defer ref.Destroy()
		assert.Equal(t, 1, runs)

		// Mutating inner (read only inside nested String() formatting) must NOT re-trigger caller Effect!
		inner.Set(99)
		assert.Equal(t, 1, runs)
	})
}

func BenchmarkZeroAllocVec3Pipeline(b *testing.B) {
	rt := NewRuntime()
	type Vec3 struct {
		X, Y, Z float64
	}

	pos := rt.NewSignal(Vec3{1, 2, 3})
	scaled := rt.NewComputed(func() Vec3 {
		p := pos.Get()
		return Vec3{p.X * 2, p.Y * 2, p.Z * 2}
	})
	var sink Vec3
	ref := rt.Effect(func() {
		sink = scaled.Get()
	})
	defer ref.Destroy()
	pos.Set(Vec3{2, 3, 4})

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		f := float64(i)
		pos.Set(Vec3{f, f + 1, f + 2})
	}
	_ = sink
}

func BenchmarkSignalSetAndComputedGet(b *testing.B) {
	rt := NewRuntime()
	s := rt.NewSignal(0)
	c := rt.NewComputed(func() int { return s.Get() * 2 })
	_ = c.Get()

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		s.Set(i)
		_ = c.Get()
	}
}

func BenchmarkCleanComputedGet(b *testing.B) {
	rt := NewRuntime()
	s := rt.NewSignal(21)
	c := rt.NewComputed(func() int { return s.Get() * 2 })
	var sink int
	ref := rt.Effect(func() {
		sink = c.Get()
	})
	defer ref.Destroy()
	_ = sink

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if c.Get() != 42 {
			b.Fatal("unexpected value")
		}
	}
}
