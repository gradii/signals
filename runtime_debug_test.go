//go:build race || sigdebug

package signals

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type debugStringerFunc func() string

func (f debugStringerFunc) String() string { return f() }

func TestDebugRuntimeOwnershipGuard(t *testing.T) {
	t.Run("nil Runtime, nil callback arguments, cross-Runtime DestroyRef, and zero-value struct receivers panic with clear diagnostics", func(t *testing.T) {
		var nilRT *Runtime
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { _ = nilRT.NewSignal(1) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { _ = nilRT.NewComputed(func() int { return 1 }) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { _ = nilRT.NewLinkedSignal(func() int { return 1 }) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() {
			_ = nilRT.NewLinkedSignalWithPrev(func() int { return 1 }, func(v int, _ *LinkedPrevious[int, int]) int { return v })
		})
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { _ = nilRT.Effect(func() {}) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.OnCleanup(func() {}) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { _ = nilRT.CreateWatch(func() {}, nil, false) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { _ = nilRT.NewDestroyRef() })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { _ = nilRT.Untrack(func() int { return 1 }) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.UntrackDo(func() {}) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.Batch(func() {}) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.Flush() })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.SetScheduler(nil) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.ScheduleAsync(func() {}) })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() {
			_ = nilRT.NewResource[int, int](nil, func(context.Context, int) (int, error) { return 0, nil })
		})
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() {
			_ = nilRT.NewResourceWithOpt[int, int](nil, func(context.Context, ResourceRequest[int]) (int, error) { return 0, nil })
		})

		// Nil callback arguments across all constructors and updaters
		rt := NewRuntime()
		s := rt.NewSignal(1)
		ls := rt.NewLinkedSignal(func() int { return 1 })
		assert.Panics(t, func() { s.Update(nil) })
		assert.Panics(t, func() { ls.Update(nil) })
		assert.Panics(t, func() { _ = rt.NewComputed[int](nil) })
		assert.Panics(t, func() { _ = rt.NewLinkedSignal[int](nil) })
		assert.Panics(t, func() { _ = rt.NewLinkedSignalWithPrev[int, int](nil, func(int, *LinkedPrevious[int, int]) int { return 0 }) })
		assert.Panics(t, func() { _ = rt.NewLinkedSignalWithPrev[int, int](s.Get, nil) })
		assert.Panics(t, func() { _ = rt.CreateWatch(nil, nil, false) })
		assert.Panics(t, func() { _ = rt.Effect(nil) })
		assert.Panics(t, func() { rt.Batch(nil) })
		assert.Panics(t, func() { _ = rt.Untrack[int](nil) })
		assert.Panics(t, func() { rt.UntrackDo(nil) })

		// Cross-Runtime DestroyRef rejection
		rt2 := NewRuntime()
		d1 := rt.NewDestroyRef()
		defer d1.Destroy()
		assert.PanicsWithValue(t, "signals: DestroyRef belongs to a different Runtime", func() {
			_ = rt2.Effect(func() {}, EffectOptions{DestroyRef: d1})
		})
		assert.PanicsWithValue(t, "signals: DestroyRef belongs to a different Runtime", func() {
			_ = rt2.NewResource[int, int](
				nil,
				func(context.Context, int) (int, error) { return 0, nil },
				ResourceOptions[int]{DestroyRef: d1},
			)
		})

		// Zero-value struct receiver guards across all exported reactive types
		var zeroSig Signal[int]
		var zeroRO ReadonlySignal[int]
		var zeroComp Computed[int]
		var zeroLS LinkedSignal[int]
		var zeroWatch Watch
		var zeroEff EffectRef
		var zeroDRef DestroyRef
		var zeroRes Resource[int]
		var zeroRORes ReadonlyResource[int]

		assert.Panics(t, func() { _ = zeroSig.Get() })
		assert.Panics(t, func() { zeroSig.Set(1) })
		assert.Panics(t, func() { _ = zeroRO.Get() })
		assert.Panics(t, func() { _ = zeroComp.Get() })
		assert.Panics(t, func() { _ = zeroLS.Get() })
		assert.Panics(t, func() { zeroLS.Set(1) })
		assert.Panics(t, func() { zeroWatch.Run() })
		assert.Panics(t, func() { zeroWatch.Destroy() })
		assert.Panics(t, func() { zeroEff.Destroy() })
		assert.Panics(t, func() { zeroDRef.Destroy() })
		assert.Panics(t, func() { _ = zeroRes.Value() })
		assert.Panics(t, func() { zeroRes.Destroy() })
		assert.Panics(t, func() { _ = zeroRORes.Value() })
		assert.Panics(t, func() { _ = zeroRORes.Status() })
	})

	t.Run("runtimeDebugState is active and non-empty in debug/race builds", func(t *testing.T) {
		assert.Greater(t, unsafe.Sizeof(runtimeDebugState{}), uintptr(0))
	})

	if runtime.GOARCH == "wasm" {
		t.Skip("skipping multi-goroutine violation tests on single-threaded wasm")
	}

	t.Run("first reactive operation automatically locks owner goroutine and rejects cross-goroutine Get/Set/Flush/AsReadonly even while owner is idle", func(t *testing.T) {
		rt := NewRuntime()
		hp := rt.NewSignal(100, SignalOptions[int]{DebugName: "playerHP"})
		ls := rt.NewLinkedSignal(hp.Get, LinkedSignalOptions[int]{DebugName: "linkedHP"})
		res := rt.NewResource(
			nil,
			func(context.Context, struct{}) (int, error) { return 1, nil },
			ResourceOptions[int]{DebugName: "resHP"},
		)
		defer res.Destroy()

		expectCrossGoroutine := func(label string, fn func()) *CrossGoroutineError {
			var caught any
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { caught = recover() }()
				fn()
			}()
			<-done
			crossErr, ok := caught.(*CrossGoroutineError)
			require.True(t, ok, "expected *CrossGoroutineError on %s, got %T (%v)", label, caught, caught)
			assert.False(t, crossErr.InLoader)
			return crossErr
		}

		crossRead := expectCrossGoroutine("Signal.Get", func() { _ = hp.Get() })
		assert.Equal(t, "playerHP", crossRead.DebugName)

		crossWrite := expectCrossGoroutine("Signal.Set", func() { hp.Set(200) })
		assert.Equal(t, "playerHP", crossWrite.DebugName)
		assert.Equal(t, 100, hp.Get(), "rejected cross-goroutine Set must not mutate signal")

		expectCrossGoroutine("Runtime.Flush", func() { rt.Flush() })
		expectCrossGoroutine("Signal.AsReadonly", func() { _ = hp.AsReadonly() })
		expectCrossGoroutine("LinkedSignal.AsReadonly", func() { _ = ls.AsReadonly() })
		expectCrossGoroutine("Resource.AsReadonly", func() { _ = res.AsReadonly() })

		// ScheduleAsync remains legal from any background goroutine.
		doneAsync := make(chan struct{})
		go func() {
			defer close(doneAsync)
			rt.ScheduleAsync(func() {
				hp.Set(250)
			})
		}()
		<-doneAsync
		rt.Flush()
		assert.Equal(t, 250, hp.Get())
	})

	t.Run("parent constructor NewRuntime() + child loop goroutine handoff works seamlessly and locks child as permanent owner", func(t *testing.T) {
		// Parent goroutine constructs Runtime (e.g., inside NewGameRoom()) without touching reactive APIs yet.
		rt := NewRuntime()

		// Background ScheduleAsync before first reactive operation does NOT steal ownership.
		preQueued := make(chan struct{})
		go func() {
			defer close(preQueued)
			rt.ScheduleAsync(func() {})
		}()
		<-preQueued

		var childSig *Signal[int]
		childReady := make(chan struct{})
		releaseChild := make(chan struct{})
		childDone := make(chan struct{})

		go func() {
			defer close(childDone)
			// Child loop performs the first reactive operation -> permanently locks child GID!
			childSig = rt.NewSignal(42, SignalOptions[int]{DebugName: "roomState"})
			rt.Flush()
			close(childReady)
			<-releaseChild
			childSig.Set(99)
			assert.Equal(t, 99, childSig.Get())
		}()

		<-childReady

		// Even the parent goroutine that originally called NewRuntime() is now rejected!
		var parentCaught any
		func() {
			defer func() { parentCaught = recover() }()
			_ = childSig.Get()
		}()
		crossErr, ok := parentCaught.(*CrossGoroutineError)
		require.True(t, ok, "expected *CrossGoroutineError when parent goroutine touches child-owned Runtime, got %T", parentCaught)
		assert.Equal(t, "roomState", crossErr.DebugName)

		close(releaseChild)
		<-childDone
	})

	t.Run("concurrent first-use race on a fresh Runtime atomically elects exactly one owner and rejects the contender without data race", func(t *testing.T) {
		for range 32 {
			rt := NewRuntime()
			start := make(chan struct{})
			var wg sync.WaitGroup
			var wins, panics sync.Map

			for id := range 2 {
				wg.Go(func() {
					<-start
					defer func() {
						if rec := recover(); rec != nil {
							if _, ok := rec.(*CrossGoroutineError); ok {
								panics.Store(id, true)
								return
							}
							panic(rec)
						}
					}()
					s := rt.NewSignal(id)
					_ = s.Get()
					wins.Store(id, true)
				})
			}
			close(start)
			wg.Wait()

			winCount := 0
			wins.Range(func(_, _ any) bool { winCount++; return true })
			panicCount := 0
			panics.Range(func(_, _ any) bool { panicCount++; return true })
			assert.Equal(t, 1, winCount, "exactly one goroutine must claim ownership")
			assert.Equal(t, 1, panicCount, "contending goroutine must deterministically panic *CrossGoroutineError")
		}
	})
}
