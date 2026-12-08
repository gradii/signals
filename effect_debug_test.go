//go:build race || sigdebug

package signals

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDebugEffectGuards(t *testing.T) {
	t.Run("OnCleanup is rejected inside DestroyRef, SetScheduler, and ScheduleAsync hooks", func(t *testing.T) {
		rt := NewRuntime()

		outerRan := false
		outer := rt.Effect(func() {
			outerRan = true

			child := rt.NewDestroyRef()
			child.OnDestroy(func() {
				assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside DestroyRef", func() {
					rt.OnCleanup(func() {})
				})
			})
			child.Destroy()

			prev := rt.SetScheduler(func(func()) {
				assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside SetScheduler", func() {
					rt.OnCleanup(func() {})
				})
			})
			pendSig := rt.NewSignal(0)
			pendEff := rt.Effect(func() { _ = pendSig.Get() })
			defer pendEff.Destroy()
			pendSig.Set(1)
			rt.SetScheduler(prev)
		})
		defer outer.Destroy()
		assert.True(t, outerRan)

		inboxChecked := false
		rt.ScheduleAsync(func() {
			inboxChecked = true
			assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside ScheduleAsync", func() {
				rt.OnCleanup(func() {})
			})
		})
		rt.Flush()
		assert.True(t, inboxChecked)
	})

	t.Run("Effect, EffectRef.Destroy, DestroyRef, Flush, SetScheduler, and Batch panic during notification phase without corrupting queued work", func(t *testing.T) {
		rt := NewRuntime()
		prevSched := rt.SetScheduler(func(func()) {})
		inboxRan := false
		rt.ScheduleAsync(func() { inboxRan = true })

		eff := rt.Effect(func() {})
		defer eff.Destroy()
		dRef := rt.NewDestroyRef()
		dRefRan := false
		dRef.OnDestroy(func() { dRefRan = true })

		s := rt.NewSignal(0)
		checked := false
		w := rt.CreateWatch(
			func() { _ = s.Get() },
			func(_ *Watch) {
				checked = true
				assert.PanicsWithValue(t, "signals: cannot call Watch.Destroy during notification phase", func() {
					eff.Destroy()
				})
				assert.PanicsWithValue(t, "signals: cannot call DestroyRef.Destroy during notification phase", func() {
					dRef.Destroy()
				})
				assert.PanicsWithValue(t, "signals: cannot call DestroyRef.OnDestroy during notification phase", func() {
					dRef.OnDestroy(func() {})
				})
				assert.PanicsWithValue(t, "signals: cannot call Effect during notification phase", func() {
					_ = rt.Effect(func() {})
				})
				assert.PanicsWithValue(t, "signals: cannot call Flush during notification phase", func() {
					rt.Flush()
				})
				assert.PanicsWithValue(t, "signals: cannot call SetScheduler during notification phase", func() {
					rt.SetScheduler(nil)
				})
				assert.PanicsWithValue(t, "signals: cannot call Batch during notification phase", func() {
					rt.Batch(func() {})
				})
			},
			false,
		)
		defer w.Destroy()
		w.Run()
		s.Set(1)

		assert.True(t, checked)
		assert.False(t, inboxRan, "rejected notification-phase Flush must not drain inbox")
		assert.False(t, dRefRan, "rejected notification-phase DestroyRef.Destroy must preserve fns")

		rt.SetScheduler(prevSched)
		rt.Flush()
		assert.True(t, inboxRan)
		dRef.Destroy()
		assert.True(t, dRefRan)
	})
}
