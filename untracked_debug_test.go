//go:build race || sigdebug

package signals

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDebugUntrackGuards(t *testing.T) {
	t.Run("Untrack and UntrackDo preserve computedDepth across nested untracked blocks", func(t *testing.T) {
		rt := NewRuntime()
		sink := rt.NewSignal(1)

		c := rt.NewComputed(func() int {
			return rt.Untrack(func() int {
				rt.UntrackDo(func() {
					sink.Set(2)
				})
				return 1
			})
		})
		assert.PanicsWithValue(t, "signals: cannot write to signals within a computed derivation", func() {
			_ = c.Get()
		})
		assert.Equal(t, 1, sink.Get())
	})

	t.Run("Untrack and UntrackDo guard active goroutine ownership on unbound Runtime", func(t *testing.T) {
		if runtime.GOARCH == "wasm" {
			t.Skip("skipping multi-goroutine guard test on single-threaded wasm")
		}
		rt := NewRuntime()
		probe := rt.NewSignal(1, SignalOptions[int]{DebugName: "untrackProbe"})

		_ = rt.Untrack(func() int {
			var caught any
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { caught = recover() }()
				_ = probe.Get()
			}()
			<-done
			_, ok := caught.(*CrossGoroutineError)
			require.True(t, ok)
			return 0
		})
	})
}
