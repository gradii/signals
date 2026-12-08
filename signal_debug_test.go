//go:build race || sigdebug

package signals

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDebugSignalGuards(t *testing.T) {
	t.Run("EqualFn forbids OnCleanup and signal mutations in debug mode", func(t *testing.T) {
		rt := NewRuntime()
		victim := rt.NewSignal(10)

		outer := rt.Effect(func() {
			s := rt.NewSignal(1, SignalOptions[int]{
				Equal: func(a, b int) bool {
					assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside EqualFn", func() {
						rt.OnCleanup(func() {})
					})
					assert.PanicsWithValue(t, "signals: cannot write to signals inside EqualFn", func() {
						victim.Set(99)
					})
					assert.PanicsWithValue(t, "signals: illegal Effect call inside EqualFn", func() {
						_ = rt.Effect(func() {})
					})
					assert.PanicsWithValue(t, "signals: illegal Batch call inside EqualFn", func() {
						rt.Batch(func() {})
					})
					return a == b
				},
			})
			s.Set(2)
		})
		defer outer.Destroy()
		assert.Equal(t, 10, victim.Get())
	})

	t.Run("Signal.String and ReadonlySignal.String forbid OnCleanup and signal mutations in debug mode", func(t *testing.T) {
		rt := NewRuntime()
		victim := rt.NewSignal(10)

		outer := rt.Effect(func() {
			sigScope := "Signal.String"
			strSig := rt.NewSignal(debugStringerFunc(func() string {
				assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside "+sigScope, func() {
					rt.OnCleanup(func() {})
				})
				assert.PanicsWithValue(t, "signals: cannot write to signals inside "+sigScope, func() {
					victim.Set(99)
				})
				return "ok"
			}))
			_ = strSig.String()

			sigScope = "ReadonlySignal.String"
			_ = strSig.AsReadonly().String()
		})
		defer outer.Destroy()
		assert.Equal(t, 10, victim.Get())
	})
}
