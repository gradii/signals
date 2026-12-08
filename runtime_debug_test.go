//go:build race || sigdebug

package signals

import (
	"context"
	"iter"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

	t.Run("OwnerCheck: SerialGoroutines allows iter.Pull + rotating CGo-style callback goroutines serially while blocking concurrent overlap and loader access", func(t *testing.T) {
		wakeCh := make(chan struct{}, 1)
		rt := NewRuntime(RuntimeOptions{
			Scheduler: func(_ func()) {
				select {
				case wakeCh <- struct{}{}:
				default:
				}
			},
			OwnerCheck: SerialGoroutines,
		})

		var (
			scope    *DestroyRef
			score    *Signal[int]
			doubled  *Computed[int]
			selected *LinkedSignal[int]
			observed int
			cleanups int
		)

		// 1. Bootstrap inside an iter.Pull coroutine (distinct runtime coroutine GID, like graphics.gd main()).
		next, stop := iter.Pull(func(yield func(int) bool) {
			scope = rt.NewDestroyRef()
			score = rt.NewSignal(10, SignalOptions[int]{DebugName: "godotScore"})
			doubled = rt.NewComputed(func() int { return score.Get() * 2 })
			selected = rt.NewLinkedSignal(doubled.Get)
			rt.Effect(func() {
				observed = selected.Get()
				rt.OnCleanup(func() { cleanups++ })
			}, EffectOptions{DestroyRef: scope})
			yield(observed)
		})
		initVal, ok := next()
		stop()
		require.True(t, ok)
		assert.Equal(t, 20, initVal)

		// Helper simulating sequential CGo extram callbacks (Ready -> Process -> OnPressed -> ExitTree),
		// each running on a freshly spawned goroutine ID but strictly serialized in time.
		runSerialCallback := func(fn func()) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				fn()
			}()
			<-done
		}

		// 2. Rotating callbacks across distinct goroutines succeed with zero false positives.
		for frame := 1; frame <= 5; frame++ {
			v := (frame + 1) * 10
			runSerialCallback(func() {
				rt.Batch(func() {
					score.Set(v)
				})
				rt.Flush()
				assert.Equal(t, v*2, observed)
			})
		}
		assert.Equal(t, 5, cleanups)

		// 3. Concurrent overlap while a callback goroutine is actively executing MUST panic *CrossGoroutineError
		//    without wedging activeOwner for subsequent frames.
		inCallback := make(chan struct{})
		releaseCallback := make(chan struct{})
		cbDone := make(chan struct{})
		go func() {
			defer close(cbDone)
			rt.Batch(func() {
				close(inCallback)
				<-releaseCallback
				score.Set(77)
			})
			rt.Flush()
		}()
		<-inCallback

		var rogueRead, rogueWrite, rogueFlush any
		rogueDone := make(chan struct{})
		go func() {
			defer close(rogueDone)
			func() {
				defer func() { rogueRead = recover() }()
				_ = score.Get()
			}()
			func() {
				defer func() { rogueWrite = recover() }()
				score.Set(999)
			}()
			func() {
				defer func() { rogueFlush = recover() }()
				rt.Flush()
			}()
		}()
		<-rogueDone

		_, okRead := rogueRead.(*CrossGoroutineError)
		require.True(t, okRead, "expected *CrossGoroutineError on concurrent Get(), got %T", rogueRead)
		_, okWrite := rogueWrite.(*CrossGoroutineError)
		require.True(t, okWrite, "expected *CrossGoroutineError on concurrent Set(), got %T", rogueWrite)
		_, okFlush := rogueFlush.(*CrossGoroutineError)
		require.True(t, okFlush, "expected *CrossGoroutineError on concurrent Flush(), got %T", rogueFlush)

		close(releaseCallback)
		<-cbDone
		assert.Equal(t, 154, observed, "legitimate owner callback must finish and subsequent rotation must remain unwedged")

		// 4. Resource background loader touching signals STILL panics *CrossGoroutineError{InLoader: true}.
		select {
		case <-wakeCh:
		default:
		}
		runSerialCallback(func() {
			res := rt.NewResource(
				score.Get,
				func(ctx context.Context, v int) (int, error) {
					_ = score.Get()
					return v, nil
				},
				ResourceOptions[int]{DestroyRef: scope},
			)
			_ = res
		})
		select {
		case <-wakeCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for loader wakeup")
		}
		runSerialCallback(func() {
			var loaderCaught any
			func() {
				defer func() { loaderCaught = recover() }()
				rt.Flush()
			}()
			crossLoader, isCross := loaderCaught.(*CrossGoroutineError)
			require.True(t, isCross, "expected *CrossGoroutineError from loader in SerialGoroutines mode, got %T", loaderCaught)
			assert.True(t, crossLoader.InLoader)
		})

		// 5. Final ExitTree teardown on yet another rotating callback goroutine succeeds cleanly.
		runSerialCallback(func() {
			scope.Destroy()
		})
	})

	t.Run("custom OwnerCheck predicate allows rotating main-thread callbacks while catching off-thread access even when Runtime is idle", func(t *testing.T) {
		var mainThreadGID atomic.Uint64
		rt := NewRuntime(RuntimeOptions{
			OwnerCheck: func() bool {
				return currentGID() == mainThreadGID.Load()
			},
		})

		runOnSimulatedMainOSThread := func(fn func()) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				mainThreadGID.Store(currentGID())
				defer mainThreadGID.Store(0)
				fn()
			}()
			<-done
		}

		var hp *Signal[int]
		runOnSimulatedMainOSThread(func() {
			hp = rt.NewSignal(100, SignalOptions[int]{DebugName: "mainThreadHP"})
		})
		runOnSimulatedMainOSThread(func() {
			hp.Set(150)
			assert.Equal(t, 150, hp.Get())
		})

		// Now Runtime is completely IDLE between frames (mainThreadGID == 0, activeOwner == 0):
		// a rogue background goroutine touching hp MUST still be caught immediately by OwnerCheck!
		var offThreadCaught any
		rogueDone := make(chan struct{})
		go func() {
			defer close(rogueDone)
			defer func() { offThreadCaught = recover() }()
			hp.Set(999)
		}()
		<-rogueDone

		crossErr, ok := offThreadCaught.(*CrossGoroutineError)
		require.True(t, ok, "expected *CrossGoroutineError when OwnerCheck returns false, got %T", offThreadCaught)
		assert.True(t, crossErr.OwnerCheckFailed)
		assert.Equal(t, "mainThreadHP", crossErr.DebugName)
		assert.Contains(t, crossErr.Error(), "RuntimeOptions.OwnerCheck")

		runOnSimulatedMainOSThread(func() {
			assert.Equal(t, 150, hp.Get(), "rejected off-thread write must not mutate signal")
		})
	})
}
