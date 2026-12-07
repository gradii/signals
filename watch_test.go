package signals

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/watch_spec.ts + Effect, DestroyRef, Batch, SetScheduler, ScheduleAsync.
func TestWatchAndEffects(t *testing.T) {
	t.Run("should create and run once, even without dependencies", func(t *testing.T) {
		runs := 0
		ref := Effect(func(_ CleanupRegisterFn) {
			runs++
		})
		defer ref.Destroy()
		assert.Equal(t, 1, runs)
	})

	t.Run("should schedule and run on signal dependency change", func(t *testing.T) {
		count := NewSignal(0)
		var runLog []int
		ref := Effect(func(_ CleanupRegisterFn) {
			runLog = append(runLog, count.Get())
		})
		defer ref.Destroy()

		assert.Equal(t, []int{0}, runLog)
		count.Set(1)
		assert.Equal(t, []int{0, 1}, runLog)
	})

	t.Run("should not schedule when an inactive branch dependency changes", func(t *testing.T) {
		inc := func(v int) int { return v + 1 }
		countA := NewSignal(0)
		countB := NewSignal(100)
		useA := NewSignal(true)

		var runLog []int
		ref := Effect(func(_ CleanupRegisterFn) {
			if useA.Get() {
				runLog = append(runLog, countA.Get())
			} else {
				runLog = append(runLog, countB.Get())
			}
		})
		defer ref.Destroy()

		assert.Equal(t, []int{0}, runLog)

		countB.Update(inc)
		assert.Equal(t, []int{0}, runLog)

		countA.Update(inc)
		assert.Equal(t, []int{0, 1}, runLog)

		useA.Set(false)
		assert.Equal(t, []int{0, 1, 101}, runLog)

		countA.Update(inc)
		assert.Equal(t, []int{0, 1, 101}, runLog)
	})

	t.Run("should not re-run effect when intermediate computed output did not change", func(t *testing.T) {
		source := NewSignal(0)
		isEven := NewComputed(func() bool { return source.Get()%2 == 0 })
		updateCounter := 0
		ref := Effect(func(_ CleanupRegisterFn) {
			_ = isEven.Get()
			updateCounter++
		})
		defer ref.Destroy()

		assert.Equal(t, 1, updateCounter)

		source.Set(1)
		assert.Equal(t, 2, updateCounter)

		source.Set(3)
		assert.Equal(t, 2, updateCounter)

		source.Set(4)
		assert.Equal(t, 3, updateCounter)
	})

	t.Run("should execute registered cleanup before next run and forget previous cleanup if not re-registered", func(t *testing.T) {
		source := NewSignal(0)
		var seen []int

		ref := Effect(func(onCleanup CleanupRegisterFn) {
			v := source.Get()
			seen = append(seen, v)
			if v == 0 {
				onCleanup(func() {
					seen = nil
				})
			}
		})
		defer ref.Destroy()

		assert.Equal(t, []int{0}, seen)

		source.Set(2)
		assert.Equal(t, []int{2}, seen)

		source.Set(3)
		assert.Equal(t, []int{2, 3}, seen)
	})

	t.Run("should not track signal reads performed inside cleanup callback", func(t *testing.T) {
		trigger := NewSignal(1)
		secret := NewSignal(100)
		runs := 0

		ref := Effect(func(onCleanup CleanupRegisterFn) {
			runs++
			_ = trigger.Get()
			onCleanup(func() {
				_ = secret.Get()
			})
		})
		defer ref.Destroy()
		assert.Equal(t, 1, runs)

		trigger.Set(2)
		assert.Equal(t, 2, runs)

		secret.Set(200)
		assert.Equal(t, 2, runs)
	})

	t.Run("should keep links alive in a dynamic graph when decoy link is dropped", func(t *testing.T) {
		decoy := NewSignal(0)
		dynamic := NewSignal(0)
		trigger := NewSignal(false)

		executed := 0
		ref := Effect(func(_ CleanupRegisterFn) {
			if executed == 0 {
				_ = decoy.Get()
			}
			_ = dynamic.Get()
			_ = trigger.Get()
			executed++
		})
		defer ref.Destroy()
		assert.Equal(t, 1, executed)

		trigger.Set(true)
		assert.Equal(t, 2, executed)

		decoy.Update(func(v int) int { return v + 1 })
		assert.Equal(t, 2, executed)

		dynamic.Update(func(v int) int { return v + 1 })
		assert.Equal(t, 3, executed)
	})

	t.Run("should keep links alive when retriggered by a self signal write in the same epoch", func(t *testing.T) {
		a := NewSignal(0)
		trigger := NewSignal(0)

		executed := 0
		ref := Effect(func(_ CleanupRegisterFn) {
			if executed == 0 {
				_ = a.Get()
				a.Update(func(v int) int { return v + 1 })
			}
			_ = trigger.Get()
			executed++
		})
		defer ref.Destroy()
		assert.Equal(t, 2, executed)

		trigger.Update(func(v int) int { return v + 1 })
		assert.Equal(t, 3, executed)
	})

	t.Run("CreateWatch should panic when reading a signal or running watch during notification phase", func(t *testing.T) {
		source := NewSignal(0)
		ranScheduler := false
		var w *Watch
		w = CreateWatch(
			func(_ CleanupRegisterFn) {
				_ = source.Get()
			},
			func(_ *Watch) {
				ranScheduler = true
				assert.Panics(t, func() { _ = source.Get() }, "reading signal during notification phase must panic")
				assert.Panics(t, func() { w.Run() }, "running watch synchronously during notification phase must panic")
			},
			false,
		)
		defer w.Destroy()

		w.Run()
		source.Set(1)
		assert.True(t, ranScheduler)
	})

	t.Run("CreateWatch destroy semantics: idempotent cleanup, disconnect from graph, ignore Notify and Run", func(t *testing.T) {
		counter := NewSignal(0)
		scheduleCount := 0
		watchRuns := 0
		cleanupRuns := 0

		w := CreateWatch(
			func(onCleanup CleanupRegisterFn) {
				watchRuns++
				_ = counter.Get()
				onCleanup(func() { cleanupRuns++ })
			},
			func(_ *Watch) { scheduleCount++ },
			false,
		)

		// Watches are not scheduled by default until Notify() or Run().
		assert.Equal(t, 0, scheduleCount)
		assert.Equal(t, 0, watchRuns)

		w.Run()
		assert.Equal(t, 1, watchRuns)
		assert.Equal(t, 0, scheduleCount)

		w.Notify()
		assert.Equal(t, 1, scheduleCount)

		w.Destroy()
		assert.Equal(t, 1, cleanupRuns, "cleanup must run once on Destroy")

		// Subsequent Destroy, Notify, Run, and upstream Set must all be no-ops.
		w.Destroy()
		assert.Equal(t, 1, cleanupRuns)

		w.Run()
		assert.Equal(t, 1, watchRuns)

		w.Notify()
		counter.Set(1)
		assert.Equal(t, 1, scheduleCount)
	})

	t.Run("Batch, DestroyRef, SetScheduler, and ScheduleAsync work seamlessly together", func(t *testing.T) {
		var pendingFlush func()
		schedCalls := 0
		prev := SetScheduler(func(flush func()) {
			schedCalls++
			pendingFlush = flush
		})
		defer SetScheduler(prev)

		d := NewDestroyRef()
		a := NewSignal(1)
		b := NewSignal(10)
		var observed []int
		cleanups := 0

		_ = Effect(func(onCleanup CleanupRegisterFn) {
			observed = append(observed, a.Get()+b.Get())
			onCleanup(func() { cleanups++ })
		}, EffectOptions{DestroyRef: d, DebugName: "sumEffect"})

		assert.Equal(t, []int{11}, observed)
		assert.Equal(t, 0, schedCalls)

		Batch(func() {
			a.Set(2)
			b.Set(20)
			assert.Equal(t, 0, schedCalls, "SetScheduler must not fire mid-Batch")
		})
		assert.Equal(t, 1, schedCalls)
		assert.Equal(t, []int{11}, observed, "effect waits for frame Flush()")

		// Post cross-goroutine updates via ScheduleAsync before Flush() -> coalesces into the same frame!
		var wg sync.WaitGroup
		wg.Go(func() {
			ScheduleAsync(func() {
				a.Set(5)
			})
		})
		wg.Wait()
		assert.Equal(t, 1, schedCalls, "ScheduleAsync coalesces with already-pending frame dispatch")

		pendingFlush()
		assert.Equal(t, []int{11, 25}, observed)
		assert.Equal(t, 1, cleanups)

		// DestroyRef tears down all bound effects and runs their final cleanup.
		d.Destroy()
		assert.Equal(t, 2, cleanups)

		a.Set(100)
		Flush()
		assert.Equal(t, []int{11, 25}, observed)
	})
}
