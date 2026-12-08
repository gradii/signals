//go:build race || sigdebug

package signals

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDebugCrossGoroutineGuard(t *testing.T) {
	if runtime.GOARCH == "wasm" {
		t.Skip("skipping multi-goroutine violation tests on single-threaded wasm")
	}

	t.Run("BindGoroutine forbids direct Get, direct Set, and direct Flush from another goroutine while allowing ScheduleAsync", func(t *testing.T) {
		rt := NewRuntime()
		rt.BindGoroutine()
		defer rt.UnbindGoroutine()

		hp := rt.NewSignal(100, SignalOptions[int]{DebugName: "playerHP"})

		// 1. Illegal direct Get() from another goroutine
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

		// 2. Illegal direct Set() from another goroutine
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

		// 3. Illegal direct Flush() from another goroutine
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

		// 4. Legal write via ScheduleAsync + main-goroutine Flush()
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

	t.Run("panics with CrossGoroutineError when Resource background loader reads or writes any Signal", func(t *testing.T) {
		wakeCh := make(chan struct{}, 1)
		rt := NewRuntime(RuntimeOptions{
			Scheduler: func(_ func()) {
				select {
				case wakeCh <- struct{}{}:
				default:
				}
			},
		})

		illegalTarget := rt.NewSignal(0, SignalOptions[int]{DebugName: "globalScore"})
		param := rt.NewSignal(1)

		res := rt.NewResource(
			param.Get,
			func(ctx context.Context, p int) (int, error) {
				// Illegal direct read/write inside background Resource loader!
				_ = illegalTarget.Get()
				return p, nil
			},
		)
		defer res.Destroy()

		select {
		case <-wakeCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for background loader to post fatal cross-goroutine error")
		}

		var caught any
		func() {
			defer func() { caught = recover() }()
			rt.Flush()
		}()

		crossErr, ok := caught.(*CrossGoroutineError)
		require.True(t, ok, "expected *CrossGoroutineError on Flush(), got %T (%v)", caught, caught)
		assert.True(t, crossErr.InLoader)
		assert.Equal(t, "globalScore", crossErr.DebugName)
		assert.Contains(t, crossErr.Error(), "Resource background loader")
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

		// Original owner goroutine still owns rt without corruption.
		s.Set(2)
		assert.Equal(t, 2, s.Get())
	})

	t.Run("enterGoroutine guards active callback execution in Untrack, UntrackDo, SetScheduler, DestroyRef.OnDestroy, and Signal.String on unbound Runtime", func(t *testing.T) {
		assertActiveGuard := func(name string, runOnG1 func(rt *Runtime, probe *Signal[int], checkG2 func())) {
			rt := NewRuntime() // intentionally NOT calling BindGoroutine: relies purely on enterGoroutine/leaveGoroutine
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
				require.True(t, ok, "%s must mark activeOwnerGID via enterGoroutine so concurrent G2 access panics with *CrossGoroutineError (got %T)", name, g2Panic)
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

		assertActiveGuard("SetScheduler", func(rt *Runtime, probe *Signal[int], checkG2 func()) {
			rt.SetScheduler(func(func()) {})
			_ = rt.Effect(func() { _ = probe.Get() })
			probe.Set(2) // leaves pending work so subsequent SetScheduler invokes callback synchronously on G1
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
			s := rt.NewSignal(customStringerFunc(func() string {
				checkG2()
				return "ok"
			}))
			_ = s.String()
		})
	})
}

type customStringerFunc func() string

func (f customStringerFunc) String() string { return f() }
