//go:build race || sigdebug

package signals

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDebugComputedGuards(t *testing.T) {
	t.Run("Computed forbids Untrack-wrapped signal writes and lifecycle side-effects", func(t *testing.T) {
		rt := NewRuntime()
		sink := rt.NewSignal(30)
		lsTarget := rt.NewLinkedSignal(func() int { return 1 })
		helperWatch := rt.CreateWatch(func() {}, nil, false)
		defer helperWatch.Destroy()
		dRef := rt.NewDestroyRef()
		defer dRef.Destroy()
		res := rt.NewResource(nil, func(_ context.Context, _ struct{}) (int, error) {
			return 1, nil
		})
		defer res.Destroy()

		assertBlocked := func(name string, op func()) {
			t.Helper()
			// 1. Direct call inside Computed
			cDirect := rt.NewComputed(func() int {
				op()
				return 1
			})
			assert.Panics(t, func() { _ = cDirect.Get() }, "%s directly inside Computed must panic in debug mode", name)

			// 2. Untrack-wrapped call inside Computed
			cUntracked := rt.NewComputed(func() int {
				return rt.Untrack(func() int {
					op()
					return 1
				})
			})
			assert.Panics(t, func() { _ = cUntracked.Get() }, "%s inside Computed+Untrack must panic in debug mode", name)
		}

		assertBlocked("Signal.Set", func() { sink.Set(99) })
		assertBlocked("Signal.Update", func() { sink.Update(func(v int) int { return v + 1 }) })
		assertBlocked("LinkedSignal.Set", func() { lsTarget.Set(99) })
		assertBlocked("LinkedSignal.Update", func() { lsTarget.Update(func(v int) int { return v + 1 }) })
		assertBlocked("Resource.Set", func() { res.Set(99) })
		assertBlocked("Resource.Update", func() { res.Update(func(v int) int { return v + 1 }) })
		assertBlocked("Resource.Reload", func() { _ = res.Reload() })
		assertBlocked("Resource.Destroy", func() { res.Destroy() })
		assertBlocked("Runtime.Effect", func() { _ = rt.Effect(func() {}) })
		assertBlocked("Runtime.Flush", func() { rt.Flush() })
		assertBlocked("Runtime.OnCleanup", func() { rt.OnCleanup(func() {}) })
		assertBlocked("Runtime.CreateWatch", func() { _ = rt.CreateWatch(func() {}, nil, false) })
		assertBlocked("Watch.Notify", func() { helperWatch.Notify() })
		assertBlocked("Watch.Run", func() { helperWatch.Run() })
		assertBlocked("Watch.Cleanup", func() { helperWatch.Cleanup() })
		assertBlocked("Watch.Destroy", func() { helperWatch.Destroy() })
		assertBlocked("DestroyRef.OnDestroy", func() { dRef.OnDestroy(func() {}) })
		assertBlocked("DestroyRef.Destroy", func() { dRef.Destroy() })
		assertBlocked("Runtime.SetScheduler", func() { rt.SetScheduler(nil) })
		assertBlocked("Runtime.NewResource", func() {
			_ = rt.NewResource(nil, func(_ context.Context, _ struct{}) (int, error) { return 0, nil })
		})

		assert.Equal(t, 30, sink.Get())
	})

	t.Run("Computed.String forbids OnCleanup and signal mutations in debug mode", func(t *testing.T) {
		rt := NewRuntime()
		victim := rt.NewSignal(10)

		outer := rt.Effect(func() {
			c := rt.NewComputed(func() debugStringerFunc {
				return func() string {
					assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside Computed.String", func() {
						rt.OnCleanup(func() {})
					})
					assert.PanicsWithValue(t, "signals: cannot write to signals inside Computed.String", func() {
						victim.Update(func(v int) int { return v + 1 })
					})
					return "ok"
				}
			})
			_ = c.String()
		})
		defer outer.Destroy()
		assert.Equal(t, 10, victim.Get())
	})
}
