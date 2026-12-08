//go:build race || sigdebug

package signals

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDebugLinkedSignalGuards(t *testing.T) {
	t.Run("LinkedSignal and LinkedSignalWithPrev forbid Untrack-wrapped writes and lifecycle side-effects", func(t *testing.T) {
		rt := NewRuntime()
		sink := rt.NewSignal(30)
		src := rt.NewSignal(1)

		lsShort := rt.NewLinkedSignal(func() int {
			rt.UntrackDo(func() {
				sink.Set(99)
			})
			return 1
		})
		assert.Panics(t, func() { _ = lsShort.Get() })

		lsPrevSource := rt.NewLinkedSignalWithPrev(
			func() int {
				rt.UntrackDo(func() {
					sink.Set(99)
				})
				return src.Get()
			},
			func(v int, _ *LinkedPrevious[int, int]) int { return v },
		)
		assert.Panics(t, func() { _ = lsPrevSource.Get() })

		lsPrevCompute := rt.NewLinkedSignalWithPrev(
			src.Get,
			func(v int, _ *LinkedPrevious[int, int]) int {
				rt.UntrackDo(func() {
					_ = rt.Effect(func() {})
				})
				return v
			},
		)
		assert.Panics(t, func() { _ = lsPrevCompute.Get() })
		assert.Equal(t, 30, sink.Get())
	})

	t.Run("LinkedSignalOptions.Set and LinkedSignal.String enforce hook-scope and rawSet-escape guards in debug mode", func(t *testing.T) {
		rt := NewRuntime()
		victim := rt.NewSignal(10)

		var escapedRawSet func(int)
		outer := rt.Effect(func() {
			ls := rt.NewLinkedSignal(func() int { return 1 }, LinkedSignalOptions[int]{
				Set: func(v int, rawSet func(int)) {
					escapedRawSet = rawSet
					assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside LinkedSignalOptions.Set", func() {
						rt.OnCleanup(func() {})
					})
					rawSet(v)
				},
			})
			ls.Set(5)

			// Invoking a stashed rawSet callback after Set() has returned must panic!
			assert.PanicsWithValue(t, "signals: LinkedSignalOptions.Set rawSet callback cannot be called after Set returns", func() {
				escapedRawSet(999)
			})
			assert.Equal(t, 5, ls.Get())

			strLS := rt.NewLinkedSignal(func() debugStringerFunc {
				return func() string {
					assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside LinkedSignal.String", func() {
						rt.OnCleanup(func() {})
					})
					assert.PanicsWithValue(t, "signals: cannot write to signals inside LinkedSignal.String", func() {
						victim.Set(99)
					})
					return "ls"
				}
			})
			_ = strLS.String()
		})
		defer outer.Destroy()
		assert.Equal(t, 10, victim.Get())
	})
}
