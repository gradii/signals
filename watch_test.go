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
		ref := Effect(func() {
			runs++
		})
		defer ref.Destroy()
		assert.Equal(t, 1, runs)
	})

	t.Run("should schedule and run on signal dependency change", func(t *testing.T) {
		count := NewSignal(0)
		var runLog []int
		ref := Effect(func() {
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
		ref := Effect(func() {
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
		ref := Effect(func() {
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

		ref := Effect(func() {
			v := source.Get()
			seen = append(seen, v)
			if v == 0 {
				OnCleanup(func() {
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

		ref := Effect(func() {
			runs++
			_ = trigger.Get()
			OnCleanup(func() {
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
		ref := Effect(func() {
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
		ref := Effect(func() {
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
			func() {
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
			func() {
				watchRuns++
				_ = counter.Get()
				OnCleanup(func() { cleanupRuns++ })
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

		_ = Effect(func() {
			observed = append(observed, a.Get()+b.Get())
			OnCleanup(func() { cleanups++ })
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

	t.Run("Flush preserves remaining queued Effects when an earlier Effect panics", func(t *testing.T) {
		prev := SetScheduler(func(func()) {})
		defer SetScheduler(prev)

		src := NewSignal(0)
		var ran1, ran2, ran3 []int

		ref1 := Effect(func() {
			v := src.Get()
			if v == 1 {
				panic("effect1 boom")
			}
			ran1 = append(ran1, v)
		})
		defer ref1.Destroy()

		ref2 := Effect(func() {
			ran2 = append(ran2, src.Get())
		})
		defer ref2.Destroy()

		ref3 := Effect(func() {
			ran3 = append(ran3, src.Get())
		})
		defer ref3.Destroy()

		assert.Equal(t, []int{0}, ran1)
		assert.Equal(t, []int{0}, ran2)
		assert.Equal(t, []int{0}, ran3)

		src.Set(1)
		assert.PanicsWithValue(t, "effect1 boom", func() {
			Flush()
		})

		// Remaining Effects 2 and 3 must NOT be zombied: next Flush executes them cleanly!
		Flush()
		assert.Equal(t, []int{0}, ran1)
		assert.Equal(t, []int{0, 1}, ran2)
		assert.Equal(t, []int{0, 1}, ran3)

		// And Effect 1 itself must also remain healthy for future updates!
		src.Set(2)
		Flush()
		assert.Equal(t, []int{0, 2}, ran1)
		assert.Equal(t, []int{0, 1, 2}, ran2)
		assert.Equal(t, []int{0, 1, 2}, ran3)
	})

	t.Run("drainInbox preserves remaining ScheduleAsync deliveries when an earlier callback panics", func(t *testing.T) {
		prev := SetScheduler(func(func()) {})
		defer SetScheduler(prev)

		var delivered []int
		ScheduleAsync(func() {
			delivered = append(delivered, 1)
			panic("async1 boom")
		})
		ScheduleAsync(func() {
			delivered = append(delivered, 2)
		})
		ScheduleAsync(func() {
			delivered = append(delivered, 3)
		})

		assert.PanicsWithValue(t, "async1 boom", func() {
			Flush()
		})
		assert.Equal(t, []int{1}, delivered)

		Flush()
		assert.Equal(t, []int{1, 2, 3}, delivered)
	})

	t.Run("DestroyRef.Destroy executes all remaining teardowns even if one panics and re-panics first error", func(t *testing.T) {
		d := NewDestroyRef()
		var order []int

		d.OnDestroy(func() { order = append(order, 1) })
		d.OnDestroy(func() {
			order = append(order, 2)
			panic("teardown2 boom")
		})
		d.OnDestroy(func() {
			order = append(order, 3)
			panic("teardown3 boom")
		})

		// LIFO order: 3 runs first (first panic), 2 runs second (also panics), 1 runs last!
		assert.PanicsWithValue(t, "teardown3 boom", func() {
			d.Destroy()
		})
		assert.Equal(t, []int{3, 2, 1}, order)
	})

	t.Run("Effect initial constructor panic detaches watcher cleanly and recovered Update panic preserves tracking", func(t *testing.T) {
		s := NewSignal(0)
		initRuns := 0
		assert.PanicsWithValue(t, "ctor boom", func() {
			_ = Effect(func() {
				initRuns++
				_ = s.Get()
				panic("ctor boom")
			})
		})
		assert.Equal(t, 1, initRuns)

		// Unreturned Effect must have detached from s so future writes do not re-fire it!
		s.Set(1)
		assert.Equal(t, 1, initRuns)

		// Inside a live Effect, recovering a panic from Signal.Update or LinkedSignal.Update must restore activeConsumer.
		trackedAfterRecover := NewSignal(10)
		mut := NewSignal(0)
		linked := NewLinkedSignal(func() int { return 1 })
		var seen []int

		ref := Effect(func() {
			func() {
				defer func() { _ = recover() }()
				mut.Update(func(int) int { panic("update boom") })
			}()
			func() {
				defer func() { _ = recover() }()
				linked.Update(func(int) int { panic("linked update boom") })
			}()
			seen = append(seen, trackedAfterRecover.Get())
		})
		defer ref.Destroy()
		assert.Equal(t, []int{10}, seen)

		trackedAfterRecover.Set(20)
		assert.Equal(t, []int{10, 20}, seen)
	})

	t.Run("SetScheduler wakes immediately if work is already pending and Flush re-notifies scheduler after mid-batch panic", func(t *testing.T) {
		// Enqueue async work while scheduler is nil (simulating fast background completion before loop setup).
		ranAsync := false
		ScheduleAsync(func() {
			ranAsync = true
		})

		wakeCount := 0
		prev := SetScheduler(func(_ func()) {
			wakeCount++
		})
		defer func() {
			SetScheduler(prev)
			Flush()
		}()

		assert.Equal(t, 1, wakeCount, "SetScheduler must notify immediately when inbox already has pending items")
		Flush()
		assert.True(t, ranAsync)

		// Now queue 2 dirty effects where the first panics: Flush unwind must re-notify customScheduler for the remaining effect.
		src := NewSignal(0)
		var secondRan []int
		e1 := Effect(func() {
			if src.Get() == 1 {
				panic("tick1 panic")
			}
		})
		defer e1.Destroy()
		e2 := Effect(func() {
			secondRan = append(secondRan, src.Get())
		})
		defer e2.Destroy()

		wakeCount = 0
		src.Set(1)
		assert.Equal(t, 1, wakeCount)

		assert.PanicsWithValue(t, "tick1 panic", func() {
			Flush()
		})
		assert.Equal(t, 2, wakeCount, "Flush unwind with remaining queued effects must re-notify customScheduler")

		Flush()
		assert.Equal(t, []int{0, 1}, secondRan)
	})

	t.Run("multiple OnCleanup registrations chain, nested Effects/helpers/UntrackDo bind accurately, and invalid contexts panic", func(t *testing.T) {
		s := NewSignal(1)
		var cleanLog []string

		registerHelper := func(label string) {
			OnCleanup(func() { cleanLog = append(cleanLog, label) })
		}

		var ref *EffectRef
		ref = Effect(func() {
			v := s.Get()
			if v == 1 {
				registerHelper("c1")
				UntrackDo(func() {
					OnCleanup(func() { cleanLog = append(cleanLog, "c2") })
				})
				// Nested Effect binds its own OnCleanup independently without clobbering outer Effect!
				child := Effect(func() {
					OnCleanup(func() { cleanLog = append(cleanLog, "child") })
				})
				OnCleanup(child.Destroy)
				OnCleanup(func() { cleanLog = append(cleanLog, "c3") })
				return
			}
			// Self-destroy mid-run, then register another cleanup afterwards:
			ref.Destroy()
			OnCleanup(func() { cleanLog = append(cleanLog, "post-destroy") })
		})
		defer ref.Destroy()

		// Calling OnCleanup outside synchronous Watch/Effect execution must panic!
		assert.Panics(t, func() {
			OnCleanup(func() {})
		})

		s.Set(2)
		assert.Equal(t, []string{"c1", "c2", "child", "c3", "post-destroy"}, cleanLog)

		// Calling OnCleanup inside a Computed pulled by a running Effect must panic!
		badComp := NewComputed(func() int {
			OnCleanup(func() { cleanLog = append(cleanLog, "bad") })
			return s.Get()
		})
		assert.Panics(t, func() {
			r := Effect(func() {
				_ = badComp.Get()
			})
			r.Destroy()
		})

		// Calling OnCleanup inside a cleanup callback itself must panic!
		trigger := NewSignal(0)
		nestedCleanupRef := Effect(func() {
			_ = trigger.Get()
			OnCleanup(func() {
				assert.Panics(t, func() {
					OnCleanup(func() {})
				})
			})
		})
		trigger.Set(1)
		nestedCleanupRef.Destroy()
	})

	t.Run("CreateWatch destroying itself inside schedule hook does not skip sibling watchers", func(t *testing.T) {
		s := NewSignal(0)
		w2Notified := 0

		var w1 *Watch
		w1 = CreateWatch(
			func() { _ = s.Get() },
			func(_ *Watch) { w1.Destroy() },
			false,
		)
		w2 := CreateWatch(
			func() { _ = s.Get() },
			func(_ *Watch) { w2Notified++ },
			false,
		)
		defer w2.Destroy()

		w1.Run()
		w2.Run()

		s.Set(1)
		assert.Equal(t, 1, w2Notified, "sibling watch w2 must still be notified when w1 destroys itself in schedule")
	})

	t.Run("nil callback arguments panic immediately across constructors", func(t *testing.T) {
		s := NewSignal(1)
		assert.Panics(t, func() { s.Update(nil) })
		assert.Panics(t, func() { _ = NewComputed[int](nil) })
		assert.Panics(t, func() { _ = NewLinkedSignal[int](nil) })
		assert.Panics(t, func() { _ = NewLinkedSignalWithPrev[int, int](nil, func(int, *LinkedPrevious[int, int]) int { return 0 }) })
		assert.Panics(t, func() { _ = NewLinkedSignalWithPrev[int, int](s.Get, nil) })
		assert.Panics(t, func() { _ = CreateWatch(nil, nil, false) })
		assert.Panics(t, func() { _ = Effect(nil) })
		assert.Panics(t, func() { Batch(nil) })
		assert.Panics(t, func() { _ = Untrack[int](nil) })
		assert.Panics(t, func() { UntrackDo(nil) })
	})
}
