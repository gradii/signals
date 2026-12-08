package signals

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withTestLoop simulates a UI/game frame scheduler that notifies wakeCh whenever rt.Flush() is needed,
// and provides flushUntil(t, cond) to drive rt.Flush() on the owning goroutine without any Wait() API.
func withTestLoop(t *testing.T) (*Runtime, func(cond func() bool)) {
	t.Helper()
	wakeCh := make(chan struct{}, 1)
	rt := NewRuntime(RuntimeOptions{Scheduler: func(_ func()) {
		select {
		case wakeCh <- struct{}{}:
		default:
		}
	}})
	t.Cleanup(func() {
		rt.Flush()
	})

	return rt, func(cond func() bool) {
		t.Helper()
		rt.Flush()
		if cond() {
			return
		}
		deadline := time.After(3 * time.Second)
		for !cond() {
			select {
			case <-wakeCh:
				rt.Flush()
			case <-deadline:
				t.Fatal("timed out waiting for Resource condition on rt.Flush()")
			}
		}
	}
}

// Comprehensive Resource test suite aligned with Angular's resource_spec.ts + Go context cancellation.
func TestResource(t *testing.T) {
	t.Run("exposes loading and resolved status and data based on reactive params via Flush", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		counter := rt.NewSignal(0)
		gate := make(chan struct{})

		res := rt.NewResource(
			counter.Get,
			func(ctx context.Context, c int) (string, error) {
				if c == 0 {
					<-gate
				}
				return fmt.Sprintf("user-%d", c), nil
			},
			ResourceOptions[string]{DefaultValue: "guest"},
		)
		defer res.Destroy()

		assert.Equal(t, ResourceLoading, res.Status())
		assert.Equal(t, "loading", res.Status().String())
		assert.True(t, res.IsLoading())
		assert.False(t, res.HasValue())
		assert.Equal(t, "guest", res.Value())
		assert.Nil(t, res.Error())

		close(gate)
		flushUntil(func() bool { return !res.IsLoading() })

		assert.Equal(t, ResourceResolved, res.Status())
		assert.True(t, res.HasValue())
		assert.Equal(t, "user-0", res.Value())
		assert.Nil(t, res.Error())

		counter.Update(func(c int) int { return c + 1 })
		assert.Equal(t, ResourceLoading, res.Status())
		assert.True(t, res.IsLoading())

		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "user-1", res.Value())
	})

	t.Run("reports idle as PreviousStatus on first load and accurate PreviousStatus thereafter", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		id := rt.NewSignal(1)
		var seenPrev []ResourceStatus

		res := rt.NewResourceWithOpt(
			func() (int, bool) { return id.Get(), true },
			func(ctx context.Context, req ResourceRequest[int]) (int, error) {
				seenPrev = append(seenPrev, req.PreviousStatus)
				if req.Params == 2 {
					return 0, errors.New("boom")
				}
				return req.Params * 10, nil
			},
		)
		defer res.Destroy()

		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, 10, res.Value())

		id.Set(2)
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceError, res.Status())

		id.Set(3)
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, 30, res.Value())

		res.Set(99)
		assert.Equal(t, ResourceLocal, res.Status())

		id.Set(4)
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, 40, res.Value())

		assert.Equal(t, []ResourceStatus{
			ResourceIdle,
			ResourceResolved,
			ResourceError,
			ResourceLocal,
		}, seenPrev)
	})

	t.Run("cancels in-flight context on param change and discards stale out-of-order responses", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		query := rt.NewSignal("first")
		firstStarted := make(chan struct{})
		firstCancelled := make(chan struct{})

		res := rt.NewResource(
			query.Get,
			func(ctx context.Context, q string) (string, error) {
				if q == "first" {
					close(firstStarted)
					<-ctx.Done()
					close(firstCancelled)
					return "STALE-FIRST", nil
				}
				return "FRESH-" + q, nil
			},
		)
		defer res.Destroy()

		<-firstStarted
		query.Set("second")
		rt.Flush() // triggers loadEffect to cancel "first" and launch "second"

		select {
		case <-firstCancelled:
		case <-time.After(2 * time.Second):
			t.Fatal("expected first loader context to be cancelled immediately on param change")
		}

		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "FRESH-second", res.Value())
	})

	t.Run("supports Idle opt-out via NewResourceWithOpt and cancels active load when transitioning to Idle", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		userID := rt.NewSignal(0)
		loaderCalls := atomic.Int32{}
		started := make(chan struct{})
		cancelled := make(chan struct{})

		res := rt.NewResourceWithOpt(
			func() (int, bool) {
				uid := userID.Get()
				if uid <= 0 {
					return 0, false
				}
				return uid, true
			},
			func(ctx context.Context, req ResourceRequest[int]) (string, error) {
				loaderCalls.Add(1)
				if req.Params == 7 {
					close(started)
					<-ctx.Done()
					close(cancelled)
					return "", ctx.Err()
				}
				return fmt.Sprintf("u:%d", req.Params), nil
			},
			ResourceOptions[string]{DefaultValue: "none"},
		)
		defer res.Destroy()

		assert.Equal(t, ResourceIdle, res.Status())
		assert.False(t, res.IsLoading())
		assert.False(t, res.HasValue())
		assert.Equal(t, "none", res.Value())
		assert.False(t, res.Reload())
		assert.Equal(t, int32(0), loaderCalls.Load())

		userID.Set(1)
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, "u:1", res.Value())

		userID.Set(7)
		rt.Flush()
		<-started
		userID.Set(0)
		rt.Flush()

		select {
		case <-cancelled:
		case <-time.After(2 * time.Second):
			t.Fatal("expected in-flight request to cancel when params opt out to Idle")
		}
		assert.Equal(t, ResourceIdle, res.Status())
		assert.Equal(t, "none", res.Value())
	})

	t.Run("handles loader error, loader panic, and params panic with Value() ResourceValueError and Get()", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		sentinel := errors.New("network down")
		mode := rt.NewSignal("err")

		res := rt.NewResource(
			func() string {
				m := mode.Get()
				if m == "param-panic" {
					panic("bad param")
				}
				return m
			},
			func(ctx context.Context, m string) (string, error) {
				switch m {
				case "err":
					return "", sentinel
				case "loader-panic":
					panic("worker exploded")
				default:
					return "ok:" + m, nil
				}
			},
			ResourceOptions[string]{DefaultValue: "fallback"},
		)
		defer res.Destroy()

		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceError, res.Status())
		assert.False(t, res.HasValue())
		assert.ErrorIs(t, res.Error(), sentinel)

		v, err := res.Get()
		assert.Equal(t, "fallback", v)
		assert.ErrorIs(t, err, sentinel)

		var panickedErr any
		func() {
			defer func() { panickedErr = recover() }()
			_ = res.Value()
		}()
		rve, ok := panickedErr.(*ResourceValueError)
		require.True(t, ok)
		assert.ErrorIs(t, rve, sentinel)

		mode.Set("loader-panic")
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceError, res.Status())
		assert.Contains(t, res.Error().Error(), "worker exploded")

		// Reloading from a loader error (where params ARE valid) returns true and retries loader!
		assert.True(t, res.Reload())
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceError, res.Status())

		mode.Set("param-panic")
		rt.Flush()
		assert.Equal(t, ResourceError, res.Status())
		assert.Contains(t, res.Error().Error(), "bad param")
		assert.False(t, res.Reload(), "Reload must return false when params() itself panicked and produced no params")

		mode.Set("healthy")
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "ok:healthy", res.Value())
	})

	t.Run("Reload retains previous value during Reloading and avoids re-running Value() effects when unchanged", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		fetchCount := atomic.Int32{}
		blockReload := make(chan struct{})

		res := rt.NewResource[struct{}, string](
			nil,
			func(ctx context.Context, _ struct{}) (string, error) {
				n := fetchCount.Add(1)
				if n == 2 {
					<-blockReload
					return "same-payload", nil
				}
				if n == 3 {
					return "updated-payload", nil
				}
				return "same-payload", nil
			},
			ResourceOptions[string]{DefaultValue: "init"},
		)
		defer res.Destroy()

		assert.False(t, res.Reload())
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, "same-payload", res.Value())

		valueEffectRuns := 0
		ref := rt.Effect(func() {
			_ = res.Value()
			valueEffectRuns++
		})
		defer ref.Destroy()
		assert.Equal(t, 1, valueEffectRuns)

		assert.True(t, res.Reload())
		rt.Flush()
		assert.Equal(t, ResourceReloading, res.Status())
		assert.True(t, res.IsLoading())
		assert.True(t, res.HasValue())
		assert.Equal(t, "same-payload", res.Value())
		assert.Equal(t, 1, valueEffectRuns)

		close(blockReload)
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, 1, valueEffectRuns, "equal reloaded payload must not re-fire Value()-only Effect")

		assert.True(t, res.Reload())
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, "updated-payload", res.Value())
		assert.Equal(t, 2, valueEffectRuns)
	})

	t.Run("Set, Update, AsReadonly, and DestroyRef cancellation work cleanly", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		id := rt.NewSignal(1)
		started := make(chan struct{})
		cancelled := make(chan struct{})

		destroyRef := rt.NewDestroyRef()
		res := rt.NewResource(
			id.Get,
			func(ctx context.Context, v int) (int, error) {
				if v == 2 {
					close(started)
					<-ctx.Done()
					close(cancelled)
					return 0, ctx.Err()
				}
				return v * 100, nil
			},
			ResourceOptions[int]{DestroyRef: destroyRef},
		)

		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, 100, res.Value())

		res.Set(555)
		assert.Equal(t, ResourceLocal, res.Status())
		assert.Equal(t, 555, res.Value())

		res.Update(func(prev int) int { return prev + 5 })
		assert.Equal(t, 560, res.AsReadonly().Value())

		equalSetAllocs := testing.AllocsPerRun(200, func() {
			res.Set(560)
			_ = res.AsReadonly()
		})
		assert.Equal(t, 0.0, equalSetAllocs, "equal Resource.Set and Resource.AsReadonly must be 0 allocs/op")

		id.Set(2)
		rt.Flush()
		<-started
		destroyRef.Destroy()

		select {
		case <-cancelled:
		case <-time.After(2 * time.Second):
			t.Fatal("DestroyRef.Destroy must cancel Resource background context")
		}
		assert.Equal(t, ResourceIdle, res.Status())
	})

	t.Run("20 parallel Resources fan out across goroutines and coalesce via SetScheduler + Flush", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		const count = 20
		destroyRef := rt.NewDestroyRef()
		defer destroyRef.Destroy()

		mult := rt.NewSignal(2)
		resources := make([]*Resource[int], count)
		for i := range count {
			idx := i + 1
			resources[i] = rt.NewResource(
				func() int { return idx * mult.Get() },
				func(ctx context.Context, p int) (int, error) {
					time.Sleep(2 * time.Millisecond)
					return p * 10, nil
				},
				ResourceOptions[int]{DestroyRef: destroyRef},
			)
		}

		total := rt.NewComputed(func() int {
			sum := 0
			for _, r := range resources {
				if !r.HasValue() {
					return -1
				}
				sum += r.Value()
			}
			return sum
		})

		observed := -1
		_ = rt.Effect(func() {
			observed = total.Get()
		}, EffectOptions{DestroyRef: destroyRef})

		flushUntil(func() bool { return observed != -1 })
		assert.Equal(t, 4200, observed)
	})

	t.Run("discards stale inbox completion when params change on main goroutine in the same frame before Flush", func(t *testing.T) {
		rt := NewRuntime()
		inboxPosted := make(chan struct{}, 4)
		prev := rt.SetScheduler(func(_ func()) {
			select {
			case inboxPosted <- struct{}{}:
			default:
			}
		})
		defer func() {
			rt.SetScheduler(prev)
			rt.Flush()
		}()

		id := rt.NewSignal(1)
		allowReq1Finish := make(chan struct{})

		res := rt.NewResource(
			id.Get,
			func(ctx context.Context, v int) (string, error) {
				if v == 1 {
					<-allowReq1Finish
				}
				return fmt.Sprintf("payload-%d", v), nil
			},
		)
		defer res.Destroy()

		// Let req 1 finish in the background and enqueue its ScheduleAsync delivery into inboxActive.
		close(allowReq1Finish)
		select {
		case <-inboxPosted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for req 1 ScheduleAsync delivery")
		}

		// BEFORE rt.Flush() drains inboxActive, change id to 2 on the main goroutine!
		// Now inboxActive holds req 1's completion while effectActive holds runLoadEffect for id == 2.
		id.Set(2)

		// rt.Flush() drains inboxActive first, then runs effectActive:
		// req 1's stale payload-1 MUST be discarded, and req 2 MUST be launched and resolved!
		rt.Flush()

		deadline := time.After(2 * time.Second)
		for res.IsLoading() {
			select {
			case <-inboxPosted:
				rt.Flush()
			case <-deadline:
				t.Fatal("timed out waiting for req 2 to resolve after same-frame param change")
			}
		}
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "payload-2", res.Value())
	})

	t.Run("Resource Set/Update/Reload panic before side-effects inside Computed and destroyed DestroyRef skips params", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		started := make(chan struct{})
		release := make(chan struct{})
		cancelled := atomic.Bool{}

		res := rt.NewResource[struct{}, int](
			nil,
			func(ctx context.Context, _ struct{}) (int, error) {
				close(started)
				select {
				case <-ctx.Done():
					cancelled.Store(true)
					return 0, ctx.Err()
				case <-release:
					return 77, nil
				}
			},
		)
		defer res.Destroy()
		<-started

		updaterRan := false
		badSet := rt.NewComputed(func() int {
			res.Set(999)
			return 0
		})
		badUpdate := rt.NewComputed(func() int {
			res.Update(func(v int) int {
				updaterRan = true
				return v + 1
			})
			return 0
		})
		badReload := rt.NewComputed(func() int {
			_ = res.Reload()
			return 0
		})

		assert.Panics(t, func() { _ = badSet.Get() })
		assert.Panics(t, func() { _ = badUpdate.Get() })
		assert.Panics(t, func() { _ = badReload.Get() })
		assert.False(t, updaterRan, "Resource.Update inside Computed must panic before calling updater")
		assert.False(t, cancelled.Load(), "Resource Set inside Computed must panic before cancelling in-flight loader")

		close(release)
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, 77, res.Value())

		// Already-destroyed DestroyRef must not invoke params() or loader().
		dead := rt.NewDestroyRef()
		dead.Destroy()
		paramsCalled := 0
		deadRes := rt.NewResource(
			func() int {
				paramsCalled++
				return 1
			},
			func(ctx context.Context, v int) (int, error) {
				return v, nil
			},
			ResourceOptions[int]{DestroyRef: dead},
		)
		assert.Equal(t, 0, paramsCalled)
		assert.Equal(t, ResourceIdle, deadRes.Status())

		// Resource.Update inside Effect untracks self-read while tracking external signals read inside updater.
		delta := rt.NewSignal(3)
		effectRuns := 0
		ref := rt.Effect(func() {
			effectRuns++
			res.Update(func(curr int) int {
				return curr + delta.Get()
			})
		})
		defer ref.Destroy()
		assert.Equal(t, 1, effectRuns)
		assert.Equal(t, 80, res.Value())

		res.Set(100) // self-mutation must not re-trigger Effect
		rt.Flush()
		assert.Equal(t, 1, effectRuns)

		delta.Set(10) // external signal read inside updater MUST re-trigger Effect
		rt.Flush()
		assert.Equal(t, 2, effectRuns)
		assert.Equal(t, 110, res.Value())
	})

	t.Run("Resource.Get honors Equal on Reload, Destroy works in read-only Watch, notification-phase DestroyRef preserves fns, and Destroy releases memory", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)

		// 1. Resource.Get() honors ResourceOptions.Equal so unchanged Reload() does not spuriously re-run Effects.
		type box struct {
			id  int
			tag string
		}
		rev := 0
		eqRes := rt.NewResource(
			nil,
			func(ctx context.Context, _ struct{}) (box, error) {
				rev++
				return box{id: 7, tag: fmt.Sprintf("r%d", rev)}, nil
			},
			ResourceOptions[box]{
				DefaultValue: box{id: 0},
				Equal:        func(a, b box) bool { return a.id == b.id },
			},
		)
		defer eqRes.Destroy()

		getRuns := 0
		var lastBox box
		getEff := rt.Effect(func() {
			v, err := eqRes.Get()
			require.NoError(t, err)
			lastBox = v
			getRuns++
		})
		defer getEff.Destroy()

		flushUntil(func() bool { return !eqRes.IsLoading() })
		assert.Equal(t, 7, lastBox.id)
		runsAfterInitialResolve := getRuns

		require.True(t, eqRes.Reload())
		flushUntil(func() bool { return !eqRes.IsLoading() })
		assert.Equal(t, runsAfterInitialResolve, getRuns, "Resource.Get Effect must not re-run when Reload resolves an Equal value")

		// 2. Destroying inside a read-only CreateWatch.Run(..., allowSignalWrites=false) succeeds cleanly and cancels Resource.
		dRef := rt.NewDestroyRef()
		bgGate := make(chan struct{})
		_ = rt.NewResource(
			nil,
			func(ctx context.Context, _ struct{}) (int, error) {
				<-ctx.Done()
				close(bgGate)
				return 0, ctx.Err()
			},
			ResourceOptions[int]{DestroyRef: dRef},
		)

		roDestroyW := rt.CreateWatch(func() {
			dRef.Destroy()
		}, nil, false)
		defer roDestroyW.Destroy()
		roDestroyW.Run()

		select {
		case <-bgGate:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for DestroyRef.Destroy to cancel Resource")
		}

		// 3. Direct res.Destroy() inside read-only CreateWatch.Run(..., false) also succeeds AND releases heavy payloads for GC
		//    even while caller retains *Resource[T].
		type bigPayload [1 << 16]byte
		var wpVal weak.Pointer[bigPayload]
		var wpParam weak.Pointer[bigPayload]

		paramSig := rt.NewSignal(new(bigPayload))
		wpParam = weak.Make(paramSig.Get())

		heavyRes := rt.NewResource(
			paramSig.Get,
			func(ctx context.Context, _ *bigPayload) (*bigPayload, error) {
				return new(bigPayload), nil
			},
		)
		flushUntil(func() bool { return !heavyRes.IsLoading() })
		wpVal = weak.Make(heavyRes.Value())
		_ = heavyRes.Error()

		// Drop external signal's reference to bigPayload, then destroy heavyRes inside a read-only Watch while keeping heavyRes alive.
		paramSig.Set(nil)
		rt.Flush()

		roDirectW := rt.CreateWatch(func() {
			heavyRes.Destroy()
		}, nil, false)
		defer roDirectW.Destroy()
		assert.NotPanics(t, func() { roDirectW.Run() })

		forceGC()
		assert.Nil(t, wpVal.Value(), "destroyed Resource must not pin last resolved T in valueComp while *Resource[T] is retained")
		assert.Nil(t, wpParam.Value(), "destroyed Resource must not pin last request R in paramsComp/extReq/state while *Resource[T] is retained")
		runtime.KeepAlive(heavyRes)
	})

	t.Run("DestroyRef batches teardowns without re-running co-owned Effects, Resource.Destroy scrubs memory before flush panic, and NewResource unwinds on flush panic", func(t *testing.T) {
		// 1. Default synchronous Runtime: DestroyRef.Destroy() must NOT spuriously re-run an Effect registered earlier on the same DestroyRef.
		rtSync := NewRuntime()
		dRef := rtSync.NewDestroyRef()
		var res *Resource[int]
		effRuns := 0
		gate := rtSync.NewSignal(false)
		_ = rtSync.Effect(func() {
			effRuns++
			if gate.Get() && res != nil {
				_ = res.Status()
			}
		}, EffectOptions{DestroyRef: dRef})

		blockCh := make(chan struct{})
		res = rtSync.NewResource(
			nil,
			func(ctx context.Context, _ struct{}) (int, error) {
				<-ctx.Done()
				close(blockCh)
				return 0, ctx.Err()
			},
			ResourceOptions[int]{DestroyRef: dRef},
		)
		gate.Set(true)
		assert.Equal(t, 2, effRuns)

		dRef.Destroy()
		<-blockCh
		assert.Equal(t, 2, effRuns, "DestroyRef.Destroy must batch teardowns so res.Destroy does not re-run co-owned Effect mid-teardown")

		// 2. Resource.Destroy() clears cached valueComp before synchronous downstream Effect flush panics,
		//    and Resolved -> Error transition also releases previous resolved T from valueComp.
		type bigChunk [1 << 16]byte
		rtLoop, flushUntil := withTestLoop(t)
		failMode := rtLoop.NewSignal(false)
		errRes := rtLoop.NewResource(
			failMode.Get,
			func(ctx context.Context, shouldFail bool) (*bigChunk, error) {
				if shouldFail {
					return nil, errors.New("load failed")
				}
				return new(bigChunk), nil
			},
		)
		defer errRes.Destroy()

		flushUntil(func() bool { return !errRes.IsLoading() })
		_, initErr := errRes.Get()
		require.NoError(t, initErr)
		wpErrTransition := weak.Make(errRes.Value())

		failMode.Set(true)
		flushUntil(func() bool { return !errRes.IsLoading() })
		assert.Equal(t, ResourceError, errRes.Status())
		forceGC()
		assert.Nil(t, wpErrTransition.Value(), "transitioning ResourceResolved -> ResourceError must clear previous resolved T from valueComp")
		runtime.KeepAlive(errRes)

		// Also verify Resolved -> Idle (opt-out), Resolved -> Loading, and Error -> Local/Resolved scrub stale projections for GC.
		optState := rtLoop.NewSignal("active")
		slowGate := make(chan struct{})
		transRes := rtLoop.NewResourceWithOpt(
			func() (string, bool) {
				m := optState.Get()
				if m == "idle" {
					return "", false
				}
				return m, true
			},
			func(ctx context.Context, req ResourceRequest[string]) (*bigChunk, error) {
				switch req.Params {
				case "slow":
					select {
					case <-slowGate:
						return new(bigChunk), nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				case "err":
					return nil, &customBigError{payload: new(bigChunk)}
				default:
					return new(bigChunk), nil
				}
			},
		)
		defer transRes.Destroy()

		flushUntil(func() bool { return !transRes.IsLoading() })
		wpIdle := weak.Make(transRes.Value())
		optState.Set("idle")
		rtLoop.Flush()
		assert.Equal(t, ResourceIdle, transRes.Status())
		forceGC()
		assert.Nil(t, wpIdle.Value(), "Resolved -> Idle opt-out must scrub previous T from valueComp")

		optState.Set("active2")
		flushUntil(func() bool { return !transRes.IsLoading() })
		wpLoading := weak.Make(transRes.Value())
		optState.Set("slow")
		rtLoop.Flush()
		assert.Equal(t, ResourceLoading, transRes.Status())
		forceGC()
		assert.Nil(t, wpLoading.Value(), "Resolved -> Loading must scrub previous T from valueComp")

		optState.Set("err")
		flushUntil(func() bool { return !transRes.IsLoading() })
		wpBigErr := makeWeakFromResourceErr[bigChunk](transRes)
		transRes.Set(new(bigChunk))
		assert.Equal(t, ResourceLocal, transRes.Status())
		forceGC()
		assert.Nil(t, wpBigErr.Value(), "Error -> Local must scrub previous error payload from errComp and valueComp.err")
		close(slowGate)
		runtime.KeepAlive(transRes)

		// Also verify Destroy clears valueComp even when an external synchronous Effect panics on ResourceIdle transition.
		rtPanic := NewRuntime()
		pRes := rtPanic.NewResource(nil, func(ctx context.Context, _ struct{}) (*bigChunk, error) {
			return new(bigChunk), nil
		})
		pRes.Set(new(bigChunk))
		wpDestroyPanic := weak.Make(pRes.Value())
		armed := false
		extEff := rtPanic.Effect(func() {
			st := pRes.Status()
			if armed && st == ResourceIdle {
				panic("downstream idle panic")
			}
		})
		defer extEff.Destroy()
		armed = true
		assert.PanicsWithValue(t, "downstream idle panic", func() {
			pRes.Destroy()
		})
		forceGC()
		assert.Nil(t, wpDestroyPanic.Value(), "Resource.Destroy must clear internal caches even if downstream Effect panics on flush")
		runtime.KeepAlive(pRes)

		// 3. NewResource unwinds and cancels its loader if a pre-queued ScheduleAsync callback panics during initial Effect Batch exit-flush.
		rtUnwind := NewRuntime()
		rtUnwind.ScheduleAsync(func() {
			panic("queued inbox panic")
		})
		loaderCancelled := make(chan struct{})
		assert.PanicsWithValue(t, "queued inbox panic", func() {
			_ = rtUnwind.NewResource(nil, func(ctx context.Context, _ struct{}) (int, error) {
				<-ctx.Done()
				close(loaderCancelled)
				return 0, ctx.Err()
			})
		})
		select {
		case <-loaderCancelled:
		case <-time.After(2 * time.Second):
			t.Fatal("unreturned NewResource must cancel in-flight loader when Batch exit-flush panics")
		}
	})

	t.Run("after Reload(), upstream signal updates whose params() projection stays equal preserve Resolved/Local value without duplicate load", func(t *testing.T) {
		rt, flushUntil := withTestLoop(t)
		rawQuery := rt.NewSignal(10)

		var loads atomic.Int32
		res := rt.NewResource(
			func() int {
				return rawQuery.Get() / 10
			},
			func(ctx context.Context, page int) (string, error) {
				n := loads.Add(1)
				return fmt.Sprintf("page-%d-load-%d", page, n), nil
			},
			ResourceOptions[string]{DefaultValue: "empty"},
		)
		defer res.Destroy()

		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "page-1-load-1", res.Value())
		assert.Equal(t, int32(1), loads.Load())

		// Manual Reload() increments reloadSeq and fetches load #2 for page 1.
		require.True(t, res.Reload())
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "page-1-load-2", res.Value())
		assert.Equal(t, int32(2), loads.Load())

		// Upstream signal changes 10 -> 12, but params() (12 / 10 == 1) is unchanged:
		// must NOT drop "page-1-load-2" to "empty" and must NOT fire load #3!
		rawQuery.Set(12)
		rt.Flush()
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "page-1-load-2", res.Value())
		assert.Equal(t, int32(2), loads.Load())

		// Also verify manual ResourceLocal override after Reload() is preserved when params() stays equal.
		res.Set("local-page-1")
		assert.Equal(t, ResourceLocal, res.Status())
		rawQuery.Set(15) // 15 / 10 == 1 (unchanged)
		rt.Flush()
		assert.Equal(t, ResourceLocal, res.Status())
		assert.Equal(t, "local-page-1", res.Value())
		assert.Equal(t, int32(2), loads.Load())

		// Once params() genuinely changes (20 / 10 == 2), Resource resets to Loading and fires load #3.
		rawQuery.Set(20)
		rt.Flush()
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "page-2-load-3", res.Value())
		assert.Equal(t, int32(3), loads.Load())
	})
}

type customBigError struct {
	payload any
}

func (e *customBigError) Error() string { return "custom big error" }

func makeWeakFromResourceErr[T any](res *Resource[*T]) weak.Pointer[T] {
	errObj := res.Error().(*customBigError)
	return weak.Make(errObj.payload.(*T))
}
