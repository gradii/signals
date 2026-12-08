package signals

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
)

func TestMemoryFootprintAndZeroAlloc(t *testing.T) {
	t.Run("64-bit struct sizes meet single-goroutine Runtime budget", func(t *testing.T) {
		if unsafe.Sizeof(uintptr(0)) != 8 {
			t.Skip("64-bit struct size assertions only")
		}
		assert.LessOrEqual(t, unsafe.Sizeof(dependencyLink{}), uintptr(48))
		assert.LessOrEqual(t, unsafe.Sizeof(producerNode{}), uintptr(56))
		assert.LessOrEqual(t, unsafe.Sizeof(consumerNode{}), uintptr(200))
		assert.LessOrEqual(t, unsafe.Sizeof(Signal[int]{}), uintptr(72))
		assert.LessOrEqual(t, unsafe.Sizeof(Computed[int]{}), uintptr(240))
		assert.LessOrEqual(t, unsafe.Sizeof(EffectRef{}), uintptr(224))
		assert.LessOrEqual(t, unsafe.Sizeof(DestroyRef{}), uintptr(40))
	})

	t.Run("strictly 1 heap allocation for NewSignal, NewComputed, and Effect; 0 steady-state allocs", func(t *testing.T) {
		rt := NewRuntime()

		sigAllocs := testing.AllocsPerRun(200, func() {
			_ = rt.NewSignal(42)
		})
		assert.Equal(t, 1.0, sigAllocs, "NewSignal must allocate strictly 1 heap object")

		statelessCompute := func() int { return 1 }
		compAllocs := testing.AllocsPerRun(200, func() {
			_ = rt.NewComputed(statelessCompute)
		})
		assert.Equal(t, 1.0, compAllocs, "NewComputed must allocate strictly 1 heap object")

		statelessEffect := func() {}
		effAllocs := testing.AllocsPerRun(200, func() {
			ref := rt.Effect(statelessEffect)
			ref.Destroy()
		})
		assert.Equal(t, 1.0, effAllocs, "Effect must allocate strictly 1 heap object (0 Owner, 0 closures)")

		s := rt.NewSignal(0)
		c := rt.NewComputed(func() int { return s.Get() * 2 })
		_ = c.Get()

		step := 1
		steadyAllocs := testing.AllocsPerRun(500, func() {
			step++
			s.Set(step)
			_ = c.Get()
		})
		assert.Equal(t, 0.0, steadyAllocs, "steady-state Set + Computed.Get must be 0 allocs/op")
		assert.Equal(t, step*2, c.Get())

		ls := rt.NewLinkedSignalWithPrev(
			s.Get,
			func(src int, prev *LinkedPrevious[int, int]) int {
				if prev == nil {
					return src
				}
				return src + prev.Value
			},
		)
		_ = ls.Get()

		linkedAndReadonlyAllocs := testing.AllocsPerRun(500, func() {
			step++
			s.Set(step)
			_ = ls.AsReadonly().Get()
			_ = s.AsReadonly().Get()
		})
		assert.Equal(t, 0.0, linkedAndReadonlyAllocs, "steady-state LinkedSignalWithPrev + AsReadonly must be 0 allocs/op")
	})
}
