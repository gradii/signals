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

func TestDebugResourceGuards(t *testing.T) {
	t.Run("nil loader, nil updater, notification-phase Destroy, and Computed Destroy panic cleanly before mutating state", func(t *testing.T) {
		rt := NewRuntime()
		assert.Panics(t, func() {
			_ = rt.NewResource[int, string](nil, nil)
		})
		assert.Panics(t, func() {
			_ = rt.NewResourceWithOpt[int, string](nil, nil)
		})

		res := rt.NewResource(nil, func(_ context.Context, _ struct{}) (int, error) {
			return 42, nil
		})
		defer res.Destroy()
		assert.Panics(t, func() {
			res.Update(nil)
		})

		badDestroy := rt.NewComputed(func() int {
			res.Destroy()
			return 0
		})
		assert.PanicsWithValue(t, "signals: cannot call Resource.Destroy within a computed derivation", func() {
			_ = badDestroy.Get()
		})

		trig := rt.NewSignal(0)
		checked := false
		w := rt.CreateWatch(
			func() { _ = trig.Get() },
			func(_ *Watch) {
				checked = true
				assert.PanicsWithValue(t, "signals: cannot call Resource.Destroy during notification phase", func() {
					res.Destroy()
				})
				assert.PanicsWithValue(t, "signals: cannot call NewResource during notification phase", func() {
					_ = rt.NewResource(nil, func(_ context.Context, _ struct{}) (int, error) { return 0, nil })
				})
			},
			false,
		)
		defer w.Destroy()
		w.Run()
		trig.Set(1)
		assert.True(t, checked)
	})

	t.Run("Resource params forbid nested NewResource, Effect, CreateWatch, Flush, Destroy, and Untrack-wrapped signal writes while keeping domain panics as ResourceError", func(t *testing.T) {
		rt := NewRuntime()
		victim := rt.NewSignal(10)
		otherRes := rt.NewResource(nil, func(_ context.Context, _ struct{}) (int, error) {
			return 1, nil
		})
		defer otherRes.Destroy()

		// 1. Nested NewResource inside params (aligned with Angular's INVALID_RESOURCE_CREATION_IN_PARAMS + rethrowFatalErrors)
		assert.PanicsWithValue(t, "signals: cannot create Resource inside Resource params", func() {
			_ = rt.NewResource(
				func() int {
					return rt.Untrack(func() int {
						_ = rt.NewResource(nil, func(_ context.Context, _ struct{}) (int, error) { return 0, nil })
						return 1
					})
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})

		// 2. Effect creation inside params
		assert.PanicsWithValue(t, "signals: cannot create Effect inside Resource params", func() {
			_ = rt.NewResource(
				func() int {
					rt.UntrackDo(func() { _ = rt.Effect(func() {}) })
					return 1
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})

		// 3. CreateWatch inside params
		assert.PanicsWithValue(t, "signals: cannot call CreateWatch inside Resource params", func() {
			_ = rt.NewResource(
				func() int {
					rt.UntrackDo(func() { _ = rt.CreateWatch(func() {}, nil, false) })
					return 1
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})

		// 4. Signal write inside params + Untrack
		assert.PanicsWithValue(t, "signals: cannot write to signals inside Resource params", func() {
			_ = rt.NewResource(
				func() int {
					rt.UntrackDo(func() { victim.Set(99) })
					return 1
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})
		assert.Equal(t, 10, victim.Get())

		// 5. Resource.Destroy inside params + Untrack
		assert.PanicsWithValue(t, "signals: cannot call Resource.Destroy inside Resource params", func() {
			_ = rt.NewResource(
				func() int {
					rt.UntrackDo(func() { otherRes.Destroy() })
					return 1
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})

		// 6. Batch inside params + Untrack
		assert.PanicsWithValue(t, "signals: cannot call Batch inside Resource params", func() {
			_ = rt.NewResource(
				func() int {
					rt.UntrackDo(func() { rt.Batch(func() {}) })
					return 1
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})

		// 7. Zero-value Signal, nil callback, and cross-Runtime contract violations inside params re-panic fatally
		assert.PanicsWithValue(t, "signals: cannot use nil or zero-value Signal; construct via Runtime.NewSignal", func() {
			_ = rt.NewResource(
				func() int {
					var zeroSig Signal[int]
					return zeroSig.Get()
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})
		assert.PanicsWithValue(t, "signals: Signal.Update updater cannot be nil", func() {
			_ = rt.NewResource(
				func() int {
					victim.Update(nil)
					return 1
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})
		rtOther := NewRuntime()
		otherSig := rtOther.NewSignal(1)
		assert.PanicsWithValue(t, "signals: cannot write to signals within a computed derivation", func() {
			_ = rt.NewResource(
				func() int {
					badComp := rtOther.NewComputed(func() int {
						otherSig.Set(2)
						return 1
					})
					return badComp.Get()
				},
				func(_ context.Context, v int) (int, error) { return v, nil },
			)
		})

		// 8. Normal user domain panic inside params STILL transitions cleanly to ResourceError (not re-panicked)!
		domainRes := rt.NewResource(
			func() int { panic("domain param error") },
			func(_ context.Context, v int) (int, error) { return v, nil },
		)
		defer domainRes.Destroy()
		assert.Equal(t, ResourceError, domainRes.Status())
		require.Error(t, domainRes.Error())
		assert.Contains(t, domainRes.Error().Error(), "domain param error")
	})

	t.Run("ResourceOptions.Equal forbids OnCleanup and signal mutations in debug mode", func(t *testing.T) {
		rt := NewRuntime()
		victim := rt.NewSignal(10)

		res := rt.NewResource(
			nil,
			func(_ context.Context, _ struct{}) (int, error) { return 1, nil },
			ResourceOptions[int]{
				Equal: func(a, b int) bool {
					assert.PanicsWithValue(t, "signals: illegal OnCleanup call inside EqualFn", func() {
						rt.OnCleanup(func() {})
					})
					assert.PanicsWithValue(t, "signals: cannot write to signals inside EqualFn", func() {
						victim.Set(99)
					})
					return a == b
				},
			},
		)
		defer res.Destroy()

		outer := rt.Effect(func() {
			res.Set(1)
			res.Set(2)
		})
		defer outer.Destroy()
		assert.Equal(t, 10, victim.Get())
	})

	t.Run("panics with CrossGoroutineError when Resource background loader reads or writes any Signal", func(t *testing.T) {
		if runtime.GOARCH == "wasm" {
			t.Skip("skipping multi-goroutine loader guard test on single-threaded wasm")
		}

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

		// Also verify zero-value Signal contract violation inside background loader re-panics fatally on Flush()
		resZero := rt.NewResource(
			param.Get,
			func(ctx context.Context, p int) (int, error) {
				var zeroSig Signal[int]
				return zeroSig.Get(), nil
			},
		)
		defer resZero.Destroy()

		select {
		case <-wakeCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for background loader zero-value contract panic")
		}

		assert.PanicsWithValue(t, "signals: cannot use nil or zero-value Signal; construct via Runtime.NewSignal", func() {
			rt.Flush()
		})
	})
}
