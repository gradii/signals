//go:build race || sigdebug

package signals

import (
	"context"
	"runtime"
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
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.BindGoroutine() })
		assert.PanicsWithValue(t, "signals: Runtime cannot be nil", func() { nilRT.UnbindGoroutine() })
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

	t.Run("BindGoroutine forbids direct Get, direct Set, and direct Flush from another goroutine while allowing ScheduleAsync", func(t *testing.T) {
		rt := NewRuntime()
		rt.BindGoroutine()
		defer rt.UnbindGoroutine()

		hp := rt.NewSignal(100, SignalOptions[int]{DebugName: "playerHP"})

		var readErr any
		doneRead := make(chan struct{})
		go func() {
			defer close(doneRead)
			defer func() { readErr = recover() }()
			_ = hp.Get()
		}()
		<-doneRead
		crossRead, ok := readErr.(*CrossGoroutineError)
		require.True(t, ok, "expected *CrossGoroutineError on cross-goroutine Get(), got %T", readErr)
		assert.Equal(t, "playerHP", crossRead.DebugName)

		var writeErr any
		doneWrite := make(chan struct{})
		go func() {
			defer close(doneWrite)
			defer func() { writeErr = recover() }()
			hp.Set(200)
		}()
		<-doneWrite
		crossWrite, ok := writeErr.(*CrossGoroutineError)
		require.True(t, ok, "expected *CrossGoroutineError on cross-goroutine Set(), got %T", writeErr)
		assert.Equal(t, "playerHP", crossWrite.DebugName)
		assert.Equal(t, 100, hp.Get(), "rejected cross-goroutine Set must not mutate signal")

		var flushErr any
		doneFlush := make(chan struct{})
		go func() {
			defer close(doneFlush)
			defer func() { flushErr = recover() }()
			rt.Flush()
		}()
		<-doneFlush
		_, ok = flushErr.(*CrossGoroutineError)
		require.True(t, ok, "expected *CrossGoroutineError on cross-goroutine Flush(), got %T", flushErr)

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

	t.Run("BindGoroutine and UnbindGoroutine reject cross-goroutine hijacking or unbinding", func(t *testing.T) {
		rt := NewRuntime()
		rt.BindGoroutine()
		defer rt.UnbindGoroutine()

		s := rt.NewSignal(1, SignalOptions[int]{DebugName: "ownedSig"})

		var bindPanic, unbindPanic any
		done := make(chan struct{})
		go func() {
			defer close(done)
			func() {
				defer func() { bindPanic = recover() }()
				rt.BindGoroutine()
			}()
			func() {
				defer func() { unbindPanic = recover() }()
				rt.UnbindGoroutine()
			}()
		}()
		<-done

		_, okBind := bindPanic.(*CrossGoroutineError)
		require.True(t, okBind, "expected *CrossGoroutineError on cross-goroutine BindGoroutine, got %T", bindPanic)
		_, okUnbind := unbindPanic.(*CrossGoroutineError)
		require.True(t, okUnbind, "expected *CrossGoroutineError on cross-goroutine UnbindGoroutine, got %T", unbindPanic)

		s.Set(2)
		assert.Equal(t, 2, s.Get())
	})

	t.Run("enterGoroutine guards active callback execution across Untrack, Batch, SetScheduler, DestroyRef, and String() on unbound Runtime", func(t *testing.T) {
		assertActiveGuard := func(name string, runOnG1 func(rt *Runtime, probe *Signal[int], checkG2 func())) {
			rt := NewRuntime()
			probe := rt.NewSignal(1, SignalOptions[int]{DebugName: name})
			checkG2 := func() {
				var g2Panic any
				done := make(chan struct{})
				go func() {
					defer close(done)
					defer func() { g2Panic = recover() }()
					_ = probe.Get()
				}()
				<-done
				_, ok := g2Panic.(*CrossGoroutineError)
				require.True(t, ok, "%s must mark activeOwnerGID via enterGoroutine (got %T)", name, g2Panic)
			}
			runOnG1(rt, probe, checkG2)
		}

		assertActiveGuard("Untrack", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			_ = rt.Untrack(func() int {
				checkG2()
				return 1
			})
		})

		assertActiveGuard("UntrackDo", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			rt.UntrackDo(func() {
				checkG2()
			})
		})

		assertActiveGuard("Batch", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			rt.Batch(func() {
				checkG2()
			})
		})

		assertActiveGuard("SetScheduler", func(rt *Runtime, probe *Signal[int], checkG2 func()) {
			rt.SetScheduler(func(func()) {})
			_ = rt.Effect(func() { _ = probe.Get() })
			probe.Set(2)
			rt.SetScheduler(func(func()) {
				checkG2()
			})
		})

		assertActiveGuard("DestroyRef.OnDestroy(already-destroyed)", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			d := rt.NewDestroyRef()
			d.Destroy()
			d.OnDestroy(func() {
				checkG2()
			})
		})

		assertActiveGuard("Signal.String", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			s := rt.NewSignal(debugStringerFunc(func() string {
				checkG2()
				return "ok"
			}))
			_ = s.String()
		})

		assertActiveGuard("ReadonlySignal.String", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			s := rt.NewSignal(debugStringerFunc(func() string {
				checkG2()
				return "ok"
			}))
			_ = s.AsReadonly().String()
		})

		assertActiveGuard("Computed.String", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			c := rt.NewComputed(func() debugStringerFunc {
				return func() string {
					checkG2()
					return "ok"
				}
			})
			_ = c.String()
		})

		assertActiveGuard("LinkedSignal.String", func(rt *Runtime, _ *Signal[int], checkG2 func()) {
			ls := rt.NewLinkedSignal(func() debugStringerFunc {
				return func() string {
					checkG2()
					return "ok"
				}
			})
			_ = ls.String()
		})
	})
}
