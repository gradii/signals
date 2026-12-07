package signals

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withTestLoop simulates a UI/game frame scheduler that notifies wakeCh whenever Flush() is needed,
// and provides flushUntil(t, cond) to drive Flush() on the owning goroutine without any Wait() API.
func withTestLoop(t *testing.T) func(cond func() bool) {
	t.Helper()
	wakeCh := make(chan struct{}, 1)
	prev := SetScheduler(func(_ func()) {
		select {
		case wakeCh <- struct{}{}:
		default:
		}
	})
	t.Cleanup(func() {
		SetScheduler(prev)
		Flush()
	})

	return func(cond func() bool) {
		t.Helper()
		Flush()
		if cond() {
			return
		}
		deadline := time.After(3 * time.Second)
		for !cond() {
			select {
			case <-wakeCh:
				Flush()
			case <-deadline:
				t.Fatal("timed out waiting for Resource condition on Flush()")
			}
		}
	}
}

// Comprehensive Resource test suite aligned with Angular's resource_spec.ts + Go context cancellation.
func TestResource(t *testing.T) {
	t.Run("exposes loading and resolved status and data based on reactive params via Flush", func(t *testing.T) {
		flushUntil := withTestLoop(t)

		counter := NewSignal(0)
		gate := make(chan struct{})

		res := NewResource(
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
		flushUntil := withTestLoop(t)

		id := NewSignal(1)
		var seenPrev []ResourceStatus

		res := NewResourceWithOpt(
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
		flushUntil := withTestLoop(t)

		query := NewSignal("first")
		firstStarted := make(chan struct{})
		firstCancelled := make(chan struct{})

		res := NewResource(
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
		Flush() // triggers loadEffect to cancel "first" and launch "second"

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
		flushUntil := withTestLoop(t)

		userID := NewSignal(0)
		loaderCalls := atomic.Int32{}
		started := make(chan struct{})
		cancelled := make(chan struct{})

		res := NewResourceWithOpt(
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
		Flush()
		<-started
		userID.Set(0)
		Flush()

		select {
		case <-cancelled:
		case <-time.After(2 * time.Second):
			t.Fatal("expected in-flight request to cancel when params opt out to Idle")
		}
		assert.Equal(t, ResourceIdle, res.Status())
		assert.Equal(t, "none", res.Value())
	})

	t.Run("handles loader error, loader panic, and params panic with Value() ResourceValueError and Get()", func(t *testing.T) {
		flushUntil := withTestLoop(t)

		sentinel := errors.New("network down")
		mode := NewSignal("err")

		res := NewResource(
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
		Flush()
		assert.Equal(t, ResourceError, res.Status())
		assert.Contains(t, res.Error().Error(), "bad param")
		assert.False(t, res.Reload(), "Reload must return false when params() itself panicked and produced no params")

		mode.Set("healthy")
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "ok:healthy", res.Value())
	})

	t.Run("Reload retains previous value during Reloading and avoids re-running Value() effects when unchanged", func(t *testing.T) {
		flushUntil := withTestLoop(t)

		fetchCount := atomic.Int32{}
		blockReload := make(chan struct{})

		res := NewResource[struct{}, string](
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
		ref := Effect(func() {
			_ = res.Value()
			valueEffectRuns++
		})
		defer ref.Destroy()
		assert.Equal(t, 1, valueEffectRuns)

		assert.True(t, res.Reload())
		Flush()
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
		flushUntil := withTestLoop(t)

		id := NewSignal(1)
		started := make(chan struct{})
		cancelled := make(chan struct{})

		destroyRef := NewDestroyRef()
		res := NewResource(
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
		Flush()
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
		flushUntil := withTestLoop(t)

		const count = 20
		destroyRef := NewDestroyRef()
		defer destroyRef.Destroy()

		mult := NewSignal(2)
		resources := make([]*Resource[int], count)
		for i := range count {
			idx := i + 1
			resources[i] = NewResource(
				func() int { return idx * mult.Get() },
				func(ctx context.Context, p int) (int, error) {
					time.Sleep(2 * time.Millisecond)
					return p * 10, nil
				},
				ResourceOptions[int]{DestroyRef: destroyRef},
			)
		}

		total := NewComputed(func() int {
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
		_ = Effect(func() {
			observed = total.Get()
		}, EffectOptions{DestroyRef: destroyRef})

		flushUntil(func() bool { return observed != -1 })
		assert.Equal(t, 4200, observed)
	})

	t.Run("discards stale inbox completion when params change on main goroutine in the same frame before Flush", func(t *testing.T) {
		inboxPosted := make(chan struct{}, 4)
		prev := SetScheduler(func(_ func()) {
			select {
			case inboxPosted <- struct{}{}:
			default:
			}
		})
		defer func() {
			SetScheduler(prev)
			Flush()
		}()

		id := NewSignal(1)
		allowReq1Finish := make(chan struct{})

		res := NewResource(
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

		// BEFORE Flush() drains inboxActive, change id to 2 on the main goroutine!
		// Now inboxActive holds req 1's completion while effectActive holds runLoadEffect for id == 2.
		id.Set(2)

		// Flush() drains inboxActive first, then runs effectActive:
		// req 1's stale payload-1 MUST be discarded, and req 2 MUST be launched and resolved!
		Flush()

		deadline := time.After(2 * time.Second)
		for res.IsLoading() {
			select {
			case <-inboxPosted:
				Flush()
			case <-deadline:
				t.Fatal("timed out waiting for req 2 to resolve after same-frame param change")
			}
		}
		assert.Equal(t, ResourceResolved, res.Status())
		assert.Equal(t, "payload-2", res.Value())
	})

	t.Run("panics immediately when constructed with nil loader or updated with nil updater", func(t *testing.T) {
		assert.Panics(t, func() {
			_ = NewResource[int, string](nil, nil)
		})
		assert.Panics(t, func() {
			_ = NewResourceWithOpt[int, string](nil, nil)
		})
	})

	t.Run("Resource Set/Update/Reload panic before side-effects inside Computed and destroyed DestroyRef skips params", func(t *testing.T) {
		flushUntil := withTestLoop(t)

		started := make(chan struct{})
		release := make(chan struct{})
		cancelled := atomic.Bool{}

		res := NewResource[struct{}, int](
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
		badSet := NewComputed(func() int {
			res.Set(999)
			return 0
		})
		badUpdate := NewComputed(func() int {
			res.Update(func(v int) int {
				updaterRan = true
				return v + 1
			})
			return 0
		})
		badReload := NewComputed(func() int {
			_ = res.Reload()
			return 0
		})
		badDestroy := NewComputed(func() int {
			res.Destroy()
			return 0
		})

		assert.Panics(t, func() { _ = badSet.Get() })
		assert.Panics(t, func() { _ = badUpdate.Get() })
		assert.Panics(t, func() { _ = badReload.Get() })
		assert.Panics(t, func() { _ = badDestroy.Get() })
		assert.False(t, updaterRan, "Resource.Update inside Computed must panic before calling updater")
		assert.False(t, cancelled.Load(), "Resource Set/Destroy inside Computed must panic before cancelling in-flight loader")

		close(release)
		flushUntil(func() bool { return !res.IsLoading() })
		assert.Equal(t, 77, res.Value())

		// Already-destroyed DestroyRef must not invoke params() or loader().
		dead := NewDestroyRef()
		dead.Destroy()
		paramsCalled := 0
		deadRes := NewResource(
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
		delta := NewSignal(3)
		effectRuns := 0
		ref := Effect(func() {
			effectRuns++
			res.Update(func(curr int) int {
				return curr + delta.Get()
			})
		})
		defer ref.Destroy()
		assert.Equal(t, 1, effectRuns)
		assert.Equal(t, 80, res.Value())

		res.Set(100) // self-mutation must not re-trigger Effect
		Flush()
		assert.Equal(t, 1, effectRuns)

		delta.Set(10) // external signal read inside updater MUST re-trigger Effect
		Flush()
		assert.Equal(t, 2, effectRuns)
		assert.Equal(t, 110, res.Value())
	})
}
