package signals

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRuntimeIsolation(t *testing.T) {
	t.Run("multiple independent Runtimes execute concurrently across goroutines with BindGoroutine and zero interference", func(t *testing.T) {
		const numRuntimes = 16
		const iterations = 100

		var wg sync.WaitGroup
		for workerID := range numRuntimes {
			wg.Go(func() {
				wakeCh := make(chan struct{}, 1)
				rt := NewRuntime(RuntimeOptions{
					Scheduler: func(_ func()) {
						select {
						case wakeCh <- struct{}{}:
						default:
						}
					},
				})
				rt.BindGoroutine()
				defer rt.UnbindGoroutine()

				destroyRef := rt.NewDestroyRef()
				defer destroyRef.Destroy()

				base := rt.NewSignal(workerID)
				doubled := rt.NewComputed(func() int {
					return base.Get() * 2
				})
				linked := rt.NewLinkedSignal(func() int {
					return doubled.Get() + 1
				})

				cleanups := 0
				lastObserved := 0
				rt.Effect(func() {
					lastObserved = linked.Get()
					rt.OnCleanup(func() {
						cleanups++
					})
				}, EffectOptions{DestroyRef: destroyRef})

				res := rt.NewResource(
					base.Get,
					func(ctx context.Context, v int) (int, error) {
						return v * 10, nil
					},
					ResourceOptions[int]{DestroyRef: destroyRef},
				)

				for step := 1; step <= iterations; step++ {
					nextVal := workerID + step
					rt.Batch(func() {
						base.Set(nextVal)
					})
					rt.Flush()
					assert.Equal(t, nextVal*2+1, lastObserved)
				}

				deadline := time.After(3 * time.Second)
				for res.IsLoading() {
					select {
					case <-wakeCh:
						rt.Flush()
					case <-deadline:
						t.Errorf("worker %d timed out waiting for Resource", workerID)
						return
					}
				}
				assert.Equal(t, (workerID+iterations)*10, res.Value())
				assert.GreaterOrEqual(t, cleanups, iterations)
			})
		}
		wg.Wait()
	})

	t.Run("nil Runtime receiver panics cleanly and cross-Runtime DestroyRef is rejected", func(t *testing.T) {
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

		rt1 := NewRuntime()
		rt2 := NewRuntime()
		d1 := rt1.NewDestroyRef()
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
	})

	t.Run("SetScheduler wakeup allocates 0 B/op via pre-bound rt.flushFn", func(t *testing.T) {
		var savedFlush func()
		rt := NewRuntime(RuntimeOptions{
			Scheduler: func(flush func()) {
				savedFlush = flush
			},
		})
		s := rt.NewSignal(0)
		ref := rt.Effect(func() { _ = s.Get() })
		defer ref.Destroy()

		step := 0
		allocs := testing.AllocsPerRun(200, func() {
			step++
			s.Set(step)
			savedFlush()
		})
		assert.Equal(t, 0.0, allocs, "custom scheduler wakeup + flush must remain 0 allocs/op")
	})

	t.Run("multiple Runtimes on the same goroutine keep dependency graphs, OnCleanup scopes, and schedulers completely isolated", func(t *testing.T) {
		rt1 := NewRuntime()
		rt2 := NewRuntime()
		rt1.BindGoroutine()
		rt2.BindGoroutine()
		defer rt1.UnbindGoroutine()
		defer rt2.UnbindGoroutine()

		s1 := rt1.NewSignal(10)
		s2 := rt2.NewSignal(100)

		rt1Runs := 0
		ref1 := rt1.Effect(func() {
			rt1Runs++
			_ = s1.Get()
			// Reading s2 (owned by rt2) takes a snapshot without linking rt1's Effect to rt2's Signal,
			// and calling rt2.OnCleanup while only rt1 has an executingWatch must panic!
			_ = s2.Get()
			assert.Panics(t, func() {
				rt2.OnCleanup(func() {})
			})
		})
		defer ref1.Destroy()
		assert.Equal(t, 1, rt1Runs)

		// Mutating s2 on rt2 must NOT trigger rt1's Effect.
		s2.Set(200)
		assert.Equal(t, 1, rt1Runs)

		// Mutating s1 on rt1 triggers rt1's Effect normally.
		s1.Set(20)
		assert.Equal(t, 2, rt1Runs)
	})
}
