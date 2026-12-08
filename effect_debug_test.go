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

	t.Run("hookScope does not leak into valid Effects using OnCleanup triggered via LinkedSignalOptions.Set, ScheduleAsync, SetScheduler, DestroyRef, or OnCleanup", func(t *testing.T) {
		rt := NewRuntime()

		// 1. LinkedSignalOptions.Set synchronous rawSet flushing downstream Effect with OnCleanup
		src := rt.NewSignal(1)
		ls := rt.NewLinkedSignal(src.Get, LinkedSignalOptions[int]{
			Set: func(v int, rawSet func(int)) {
				rawSet(v * 10)
			},
		})
		lsCleanups := 0
		lsObserved := 0
		lsEff := rt.Effect(func() {
			lsObserved = ls.Get()
			rt.OnCleanup(func() { lsCleanups++ })
		})
		defer lsEff.Destroy()
		assert.Equal(t, 1, lsObserved)

		ls.Set(5)
		assert.Equal(t, 50, lsObserved)
		assert.Equal(t, 1, lsCleanups)

		// 2. ScheduleAsync callback creating a new Effect that registers OnCleanup
		var asyncEff *EffectRef
		asyncSig := rt.NewSignal("init")
		asyncCleanups := 0
		rt.ScheduleAsync(func() {
			asyncEff = rt.Effect(func() {
				_ = asyncSig.Get()
				rt.OnCleanup(func() { asyncCleanups++ })
			})
		})
		rt.Flush()
		if asyncEff != nil {
			defer asyncEff.Destroy()
		}
		asyncSig.Set("next")
		assert.Equal(t, 1, asyncCleanups)

		// 3. Synchronous owner-goroutine SetScheduler wrapper calling flush() on Effect with OnCleanup
		schedSig := rt.NewSignal(0)
		schedCleanups := 0
		schedEff := rt.Effect(func() {
			_ = schedSig.Get()
			rt.OnCleanup(func() { schedCleanups++ })
		})
		defer schedEff.Destroy()
		prev := rt.SetScheduler(func(flush func()) {
			flush()
		})
		schedSig.Set(1)
		rt.SetScheduler(prev)
		assert.Equal(t, 1, schedCleanups)

		// 4. DestroyRef.OnDestroy mutating a signal that triggers a sibling Effect with OnCleanup
		sibSig := rt.NewSignal(0)
		sibCleanups := 0
		sibEff := rt.Effect(func() {
			_ = sibSig.Get()
			rt.OnCleanup(func() { sibCleanups++ })
		})
		defer sibEff.Destroy()
		d := rt.NewDestroyRef()
		d.OnDestroy(func() {
			sibSig.Set(1)
		})
		d.Destroy()
		assert.Equal(t, 1, sibCleanups)
	})

	t.Run("Batch is rejected inside Computed derivations", func(t *testing.T) {
		rt := NewRuntime()
		c := rt.NewComputed(func() int {
			rt.Batch(func() {})
			return 1
		})
		assert.PanicsWithValue(t, "signals: cannot call Batch within a computed derivation", func() {
			_ = c.Get()
		})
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
