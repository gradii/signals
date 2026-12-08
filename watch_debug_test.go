//go:build race || sigdebug

package signals

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDebugWatchGuards(t *testing.T) {
	t.Run("OnCleanup rejects Computed derivations, notification phase, and nested OnCleanup callbacks", func(t *testing.T) {
		rt := NewRuntime()
		s := rt.NewSignal(0)

		// 1. Direct Computed pulled inside running Effect cannot hijack Effect's executingWatch
		badComp := rt.NewComputed(func() int {
			rt.OnCleanup(func() {})
			return s.Get()
		})
		assert.Panics(t, func() {
			ref := rt.Effect(func() {
				_ = badComp.Get()
			})
			ref.Destroy()
		})

		// 2. Notification phase rejects OnCleanup and all Watch lifecycle mutations
		checked := false
		var w *Watch
		w = rt.CreateWatch(
			func() {
				_ = s.Get()
				rt.OnCleanup(func() {
					assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside OnCleanup", func() {
						rt.OnCleanup(func() {})
					})
				})
			},
			func(_ *Watch) {
				checked = true
				assert.PanicsWithValue(t, "signals: OnCleanup cannot be called during notification phase", func() {
					rt.OnCleanup(func() {})
				})
				assert.PanicsWithValue(t, "signals: cannot call Watch.Destroy during notification phase", func() {
					w.Destroy()
				})
				assert.PanicsWithValue(t, "signals: cannot call Watch.Notify during notification phase", func() {
					w.Notify()
				})
				assert.PanicsWithValue(t, "signals: cannot call Watch.Cleanup during notification phase", func() {
					w.Cleanup()
				})
				assert.PanicsWithValue(t, "signals: schedulers cannot synchronously execute watches while scheduling", func() {
					w.Run()
				})
				assert.PanicsWithValue(t, "signals: cannot call CreateWatch during notification phase", func() {
					_ = rt.CreateWatch(func() {}, nil, false)
				})
			},
			false,
		)
		w.Run()
		s.Set(1)
		w.Run()
		w.Destroy()
		assert.True(t, checked)
	})
}
