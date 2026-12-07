package signals

import (
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"
)

func setupDestroyedEffectWeakRef(source *Signal[int]) weak.Pointer[EffectRef] {
	ref := Effect(func(_ CleanupRegisterFn) {
		_ = source.Get()
	})
	wp := weak.Make(ref)

	// Non-live computed that also reads source (exact port of signal_graph_leak_spec.ts:29-31)
	derived := NewComputed(func() int { return source.Get() + 1 })
	_ = derived.Get()

	ref.Destroy()
	return wp
}

func setupNonLiveComputedWeakRef(source *Signal[int]) weak.Pointer[Computed[int]] {
	derived := NewComputed(func() int { return source.Get() + 1 })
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
		source := NewSignal(0)
		wp := setupDestroyedEffectWeakRef(source)

		forceGC()
		assert.Nil(t, wp.Value(), "destroyed EffectRef must be collected by GC")
		runtime.KeepAlive(source)
	})

	t.Run("should GC destroyed effects across repeated create/destroy cycles", func(t *testing.T) {
		source := NewSignal(0)
		derived := NewComputed(func() int { return source.Get() + 1 })
		_ = derived.Get()

		refs := make([]weak.Pointer[EffectRef], 5)
		for i := range 5 {
			refs[i] = setupDestroyedEffectWeakRef(source)
		}

		forceGC()
		for i, wp := range refs {
			assert.Nilf(t, wp.Value(), "cycle %d destroyed EffectRef must be collected by GC", i)
		}
		runtime.KeepAlive(source)
		runtime.KeepAlive(derived)
	})

	t.Run("should GC an unreferenced non-live computed reading a long-lived signal", func(t *testing.T) {
		source := NewSignal(42)
		wp := setupNonLiveComputedWeakRef(source)

		forceGC()
		assert.Nil(t, wp.Value(), "unreferenced non-live Computed must be collected by GC")
		runtime.KeepAlive(source)
	})
}
