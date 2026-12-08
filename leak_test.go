package signals

import (
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"
)

func setupDestroyedEffectWeakRef(rt *Runtime, source *Signal[int]) weak.Pointer[EffectRef] {
	ref := rt.Effect(func() {
		_ = source.Get()
	})
	wp := weak.Make(ref)

	// Non-live computed that also reads source (exact port of signal_graph_leak_spec.ts:29-31)
	derived := rt.NewComputed(func() int { return source.Get() + 1 })
	_ = derived.Get()

	ref.Destroy()
	return wp
}

func setupNonLiveComputedWeakRef(rt *Runtime, source *Signal[int]) weak.Pointer[Computed[int]] {
	derived := rt.NewComputed(func() int { return source.Get() + 1 })
	_ = derived.Get()
	return weak.Make(derived)
}

func forceGC() {
	for range 4 {
		runtime.GC()
	}
}

// Ported from Angular packages/core/test/signals/signal_graph_leak_spec.ts using Go weak.Pointer + runtime.GC().
func TestSignalGraphGCLeaks(t *testing.T) {
	t.Run("should GC a destroyed effect when a non-live computed reads the same producer", func(t *testing.T) {
		rt := NewRuntime()
		source := rt.NewSignal(0)
		wp := setupDestroyedEffectWeakRef(rt, source)

		forceGC()
		assert.Nil(t, wp.Value(), "destroyed EffectRef must be collected by GC")
		runtime.KeepAlive(source)
		runtime.KeepAlive(rt)
	})

	t.Run("should GC destroyed effects across repeated create/destroy cycles", func(t *testing.T) {
		rt := NewRuntime()
		source := rt.NewSignal(0)
		derived := rt.NewComputed(func() int { return source.Get() + 1 })
		_ = derived.Get()

		refs := make([]weak.Pointer[EffectRef], 5)
		for i := range 5 {
			refs[i] = setupDestroyedEffectWeakRef(rt, source)
		}

		forceGC()
		for i, wp := range refs {
			assert.Nilf(t, wp.Value(), "cycle %d destroyed EffectRef must be collected by GC", i)
		}
		runtime.KeepAlive(source)
		runtime.KeepAlive(derived)
		runtime.KeepAlive(rt)
	})

	t.Run("should GC an unreferenced non-live computed reading a long-lived signal", func(t *testing.T) {
		rt := NewRuntime()
		source := rt.NewSignal(42)
		wp := setupNonLiveComputedWeakRef(rt, source)

		forceGC()
		assert.Nil(t, wp.Value(), "unreferenced non-live Computed must be collected by GC")
		runtime.KeepAlive(source)
		runtime.KeepAlive(rt)
	})
}
