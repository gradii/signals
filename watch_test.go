package signals

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/watch_spec.ts + Effect, DestroyRef, Batch, SetScheduler, ScheduleAsync.
func TestWatchAndEffects(t *testing.T) {
	t.Run("should create and run once, even without dependencies", func(t *testing.T) {
		rt := NewRuntime()
		runs := 0
		ref := rt.Effect(func() {
			runs++
		})
		defer ref.Destroy()
		assert.Equal(t, 1, runs)
	})

	t.Run("should schedule and run on signal dependency change", func(t *testing.T) {
		rt := NewRuntime()
		count := rt.NewSignal(0)
		var runLog []int
		ref := rt.Effect(func() {
			runLog = append(runLog, count.Get())
		})
		defer ref.Destroy()

		assert.Equal(t, []int{0}, runLog)
		count.Set(1)
		assert.Equal(t, []int{0, 1}, runLog)
	})

	t.Run("should not schedule when an inactive branch dependency changes", func(t *testing.T) {
		rt := NewRuntime()
		inc := func(v int) int { return v + 1 }
		countA := rt.NewSignal(0)
		countB := rt.NewSignal(100)
		useA := rt.NewSignal(true)

		var runLog []int
		ref := rt.Effect(func() {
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
		rt := NewRuntime()
		source := rt.NewSignal(0)
		isEven := rt.NewComputed(func() bool { return source.Get()%2 == 0 })
		updateCounter := 0
		ref := rt.Effect(func() {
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
		rt := NewRuntime()
		source := rt.NewSignal(0)
		var seen []int

		ref := rt.Effect(func() {
			v := source.Get()
			seen = append(seen, v)
			if v == 0 {
				rt.OnCleanup(func() {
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
		rt := NewRuntime()
		trigger := rt.NewSignal(1)
		secret := rt.NewSignal(100)
		runs := 0

		ref := rt.Effect(func() {
			runs++
			_ = trigger.Get()
			rt.OnCleanup(func() {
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
		rt := NewRuntime()
		decoy := rt.NewSignal(0)
		dynamic := rt.NewSignal(0)
		trigger := rt.NewSignal(false)

		executed := 0
		ref := rt.Effect(func() {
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
		rt := NewRuntime()
		a := rt.NewSignal(0)
		trigger := rt.NewSignal(0)

		executed := 0
		ref := rt.Effect(func() {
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
		rt := NewRuntime()
		source := rt.NewSignal(0)
		ranScheduler := false
		var w *Watch
		w = rt.CreateWatch(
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
		rt := NewRuntime()
		counter := rt.NewSignal(0)
		scheduleCount := 0
		watchRuns := 0
		cleanupRuns := 0

		w := rt.CreateWatch(
			func() {
				watchRuns++
				_ = counter.Get()
				rt.OnCleanup(func() { cleanupRuns++ })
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
		rt := NewRuntime()
		var pendingFlush func()
		schedCalls := 0
		prev := rt.SetScheduler(func(flush func()) {
			schedCalls++
			pendingFlush = flush
		})
		defer rt.SetScheduler(prev)

		d := rt.NewDestroyRef()
		a := rt.NewSignal(1)
		b := rt.NewSignal(10)
		var observed []int
		cleanups := 0

		_ = rt.Effect(func() {
			observed = append(observed, a.Get()+b.Get())
			rt.OnCleanup(func() { cleanups++ })
		}, EffectOptions{DestroyRef: d, DebugName: "sumEffect"})

		assert.Equal(t, []int{11}, observed)
		assert.Equal(t, 0, schedCalls)

		rt.Batch(func() {
			a.Set(2)
			b.Set(20)
			assert.Equal(t, 0, schedCalls, "SetScheduler must not fire mid-Batch")
		})
		assert.Equal(t, 1, schedCalls)
		assert.Equal(t, []int{11}, observed, "effect waits for frame rt.Flush()")

		// Post cross-goroutine updates via ScheduleAsync before rt.Flush() -> coalesces into the same frame!
		var wg sync.WaitGroup
		wg.Go(func() {
			rt.ScheduleAsync(func() {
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
		rt.Flush()
		assert.Equal(t, []int{11, 25}, observed)
	})

	t.Run("Flush preserves remaining queued Effects when an earlier Effect panics", func(t *testing.T) {
		rt := NewRuntime()
		prev := rt.SetScheduler(func(func()) {})
		defer rt.SetScheduler(prev)

		src := rt.NewSignal(0)
		var ran1, ran2, ran3 []int

		ref1 := rt.Effect(func() {
			v := src.Get()
			if v == 1 {
				panic("effect1 boom")
			}
			ran1 = append(ran1, v)
		})
		defer ref1.Destroy()

		ref2 := rt.Effect(func() {
			ran2 = append(ran2, src.Get())
		})
		defer ref2.Destroy()

		ref3 := rt.Effect(func() {
			ran3 = append(ran3, src.Get())
		})
		defer ref3.Destroy()

		assert.Equal(t, []int{0}, ran1)
		assert.Equal(t, []int{0}, ran2)
		assert.Equal(t, []int{0}, ran3)

		src.Set(1)
		assert.PanicsWithValue(t, "effect1 boom", func() {
			rt.Flush()
		})

		// Remaining Effects 2 and 3 must NOT be zombied: next Flush executes them cleanly!
		rt.Flush()
		assert.Equal(t, []int{0}, ran1)
		assert.Equal(t, []int{0, 1}, ran2)
		assert.Equal(t, []int{0, 1}, ran3)

		// And Effect 1 itself must also remain healthy for future updates!
		src.Set(2)
		rt.Flush()
		assert.Equal(t, []int{0, 2}, ran1)
		assert.Equal(t, []int{0, 1, 2}, ran2)
		assert.Equal(t, []int{0, 1, 2}, ran3)
	})

	t.Run("drainInbox preserves remaining ScheduleAsync deliveries when an earlier callback panics", func(t *testing.T) {
		rt := NewRuntime()
		prev := rt.SetScheduler(func(func()) {})
		defer rt.SetScheduler(prev)

		var delivered []int
		rt.ScheduleAsync(func() {
			delivered = append(delivered, 1)
			panic("async1 boom")
		})
		rt.ScheduleAsync(func() {
			delivered = append(delivered, 2)
		})
		rt.ScheduleAsync(func() {
			delivered = append(delivered, 3)
		})

		assert.PanicsWithValue(t, "async1 boom", func() {
			rt.Flush()
		})
		assert.Equal(t, []int{1}, delivered)

		rt.Flush()
		assert.Equal(t, []int{1, 2, 3}, delivered)
	})

	t.Run("DestroyRef.Destroy executes all remaining teardowns even if one panics and re-panics first error", func(t *testing.T) {
		rt := NewRuntime()
		d := rt.NewDestroyRef()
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
		rt := NewRuntime()
		s := rt.NewSignal(0)
		initRuns := 0
		assert.PanicsWithValue(t, "ctor boom", func() {
			_ = rt.Effect(func() {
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
		trackedAfterRecover := rt.NewSignal(10)
		mut := rt.NewSignal(0)
		linked := rt.NewLinkedSignal(func() int { return 1 })
		var seen []int

		ref := rt.Effect(func() {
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
		rt := NewRuntime()
		// Enqueue async work while scheduler is nil (simulating fast background completion before loop setup).
		ranAsync := false
		rt.ScheduleAsync(func() {
			ranAsync = true
		})

		wakeCount := 0
		prev := rt.SetScheduler(func(_ func()) {
			wakeCount++
		})
		defer func() {
			rt.SetScheduler(prev)
			rt.Flush()
		}()

		assert.Equal(t, 1, wakeCount, "SetScheduler must notify immediately when inbox already has pending items")
		rt.Flush()
		assert.True(t, ranAsync)

		// Now queue 2 dirty effects where the first panics: Flush unwind must re-notify customScheduler for the remaining effect.
		src := rt.NewSignal(0)
		var secondRan []int
		e1 := rt.Effect(func() {
			if src.Get() == 1 {
				panic("tick1 panic")
			}
		})
		defer e1.Destroy()
		e2 := rt.Effect(func() {
			secondRan = append(secondRan, src.Get())
		})
		defer e2.Destroy()

		wakeCount = 0
		src.Set(1)
		assert.Equal(t, 1, wakeCount)

		assert.PanicsWithValue(t, "tick1 panic", func() {
			rt.Flush()
		})
		assert.Equal(t, 2, wakeCount, "Flush unwind with remaining queued effects must re-notify customScheduler")

		rt.Flush()
		assert.Equal(t, []int{0, 1}, secondRan)
	})

	t.Run("multiple OnCleanup registrations chain, nested Effects/helpers/UntrackDo bind accurately, and invalid contexts panic", func(t *testing.T) {
		rt := NewRuntime()
		s := rt.NewSignal(1)
		var cleanLog []string

		registerHelper := func(label string) {
			rt.OnCleanup(func() { cleanLog = append(cleanLog, label) })
		}

		var ref *EffectRef
		ref = rt.Effect(func() {
			v := s.Get()
			if v == 1 {
				registerHelper("c1")
				rt.UntrackDo(func() {
					rt.OnCleanup(func() { cleanLog = append(cleanLog, "c2") })
				})
				// Nested Effect binds its own OnCleanup independently without clobbering outer Effect!
				child := rt.Effect(func() {
					rt.OnCleanup(func() { cleanLog = append(cleanLog, "child") })
				})
				rt.OnCleanup(child.Destroy)
				rt.OnCleanup(func() { cleanLog = append(cleanLog, "c3") })
				return
			}
			// Self-destroy mid-run, then register another cleanup afterwards:
			ref.Destroy()
			rt.OnCleanup(func() { cleanLog = append(cleanLog, "post-destroy") })
		})
		defer ref.Destroy()

		// Calling OnCleanup outside synchronous Watch/Effect execution must panic!
		assert.Panics(t, func() {
			rt.OnCleanup(func() {})
		})

		s.Set(2)
		assert.Equal(t, []string{"c1", "c2", "child", "c3", "post-destroy"}, cleanLog)

		// Calling OnCleanup inside a Computed pulled by a running Effect must panic!
		badComp := rt.NewComputed(func() int {
			rt.OnCleanup(func() { cleanLog = append(cleanLog, "bad") })
			return s.Get()
		})
		assert.Panics(t, func() {
			r := rt.Effect(func() {
				_ = badComp.Get()
			})
			r.Destroy()
		})

		// Calling OnCleanup inside a cleanup callback itself must panic!
		trigger := rt.NewSignal(0)
		nestedCleanupRef := rt.Effect(func() {
			_ = trigger.Get()
			rt.OnCleanup(func() {
				assert.Panics(t, func() {
					rt.OnCleanup(func() {})
				})
			})
		})
		trigger.Set(1)
		nestedCleanupRef.Destroy()
	})

	t.Run("CreateWatch destroying itself inside schedule hook does not skip sibling watchers", func(t *testing.T) {
		rt := NewRuntime()
		s := rt.NewSignal(0)
		w2Notified := 0

		var w1 *Watch
		w1 = rt.CreateWatch(
			func() { _ = s.Get() },
			func(_ *Watch) { w1.Destroy() },
			false,
		)
		w2 := rt.CreateWatch(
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
		rt := NewRuntime()
		s := rt.NewSignal(1)
		assert.Panics(t, func() { s.Update(nil) })
		assert.Panics(t, func() { _ = rt.NewComputed[int](nil) })
		assert.Panics(t, func() { _ = rt.NewLinkedSignal[int](nil) })
		assert.Panics(t, func() { _ = rt.NewLinkedSignalWithPrev[int, int](nil, func(int, *LinkedPrevious[int, int]) int { return 0 }) })
		assert.Panics(t, func() { _ = rt.NewLinkedSignalWithPrev[int, int](s.Get, nil) })
		assert.Panics(t, func() { _ = rt.CreateWatch(nil, nil, false) })
		assert.Panics(t, func() { _ = rt.Effect(nil) })
		assert.Panics(t, func() { rt.Batch(nil) })
		assert.Panics(t, func() { _ = rt.Untrack[int](nil) })
		assert.Panics(t, func() { rt.UntrackDo(nil) })
	})

	t.Run("Flush panics during notification phase, DestroyRef isolates parent Effect tracking, and Watch.Run blocks re-entrancy", func(t *testing.T) {
		rt := NewRuntime()
		// 1. Calling rt.Flush() inside CreateWatch schedule hook panics before draining inbox.
		prevSched := rt.SetScheduler(func(func()) {})
		inboxRan := false
		rt.ScheduleAsync(func() { inboxRan = true })
		s := rt.NewSignal(0)
		w := rt.CreateWatch(
			func() { _ = s.Get() },
			func(_ *Watch) {
				assert.Panics(t, func() { rt.Flush() })
				assert.False(t, inboxRan, "Flush rejected in notification phase must not drain inbox")
			},
			false,
		)
		defer w.Destroy()
		w.Run()
		s.Set(1)
		assert.False(t, inboxRan)
		rt.SetScheduler(prevSched)
		rt.Flush()
		assert.True(t, inboxRan)

		// 2. Destroying a child DestroyRef inside a parent Effect must not track signals or leak OnCleanup into parent.
		childSecret := rt.NewSignal(10)
		childRef := rt.NewDestroyRef()
		childRef.OnDestroy(func() {
			_ = childSecret.Get()
			assert.Panics(t, func() { rt.OnCleanup(func() {}) })
		})
		parentRuns := 0
		parentTrigger := rt.NewSignal(0)
		parent := rt.Effect(func() {
			_ = parentTrigger.Get()
			parentRuns++
			childRef.Destroy()
		})
		defer parent.Destroy()
		assert.Equal(t, 1, parentRuns)
		childSecret.Set(20)
		assert.Equal(t, 1, parentRuns, "parent Effect must not track signals read inside child DestroyRef.Destroy")

		// 3. Failed Effect constructor must not append dead callback into DestroyRef, and Watch.Destroy clears fn even if cleanup panics.
		longLived := rt.NewDestroyRef()
		assert.PanicsWithValue(t, "init fail", func() {
			_ = rt.Effect(func() { panic("init fail") }, EffectOptions{DestroyRef: longLived})
		})
		assert.Empty(t, longLived.fns)

		panicWatch := rt.CreateWatch(func() {
			rt.OnCleanup(func() { panic("cleanup boom") })
		}, nil, false)
		panicWatch.Run()
		assert.PanicsWithValue(t, "cleanup boom", func() { panicWatch.Destroy() })
		assert.Nil(t, panicWatch.fn)
		assert.Nil(t, panicWatch.schedule)

		// 4. Re-entrant Watch.Run() inside fn is ignored without corrupting dependency links.
		reentSig := rt.NewSignal(1)
		reentRuns := 0
		var reentW *Watch
		reentW = rt.CreateWatch(func() {
			reentRuns++
			_ = reentSig.Get()
			if reentRuns == 1 {
				reentW.Run() // recursive re-entry must be a safe no-op
			}
		}, nil, false)
		defer reentW.Destroy()
		reentW.Run()
		assert.Equal(t, 1, reentRuns)
		reentSig.Set(2)
		reentW.Run()
		assert.Equal(t, 2, reentRuns)
	})

	t.Run("OnCleanup self-destroy does not nil-panic and OnCleanup panic preserves Effect dependencies", func(t *testing.T) {
		rt := NewRuntime()
		// 1. Self-destroying inside OnCleanup before next run must exit cleanly without calling nil fn.
		s1 := rt.NewSignal(0)
		runs1 := 0
		var ref1 *EffectRef
		ref1 = rt.Effect(func() {
			_ = s1.Get()
			runs1++
			rt.OnCleanup(func() {
				ref1.Destroy()
			})
		})
		assert.Equal(t, 1, runs1)
		assert.NotPanics(t, func() {
			s1.Set(1)
		})
		assert.Equal(t, 1, runs1, "effect destroyed inside OnCleanup must not re-run")

		// 2. Panic inside OnCleanup must preserve existing dependency links for future signal updates.
		s2 := rt.NewSignal(0)
		var seen []int
		ref2 := rt.Effect(func() {
			v := s2.Get()
			seen = append(seen, v)
			if v == 0 {
				rt.OnCleanup(func() {
					panic("cleanup failed once")
				})
			}
		})
		defer ref2.Destroy()
		assert.Equal(t, []int{0}, seen)

		assert.PanicsWithValue(t, "cleanup failed once", func() {
			s2.Set(1)
		})
		assert.Equal(t, []int{0}, seen)

		// Next signal update must still notify ref2 because dependencies were preserved!
		s2.Set(2)
		assert.Equal(t, []int{0, 2}, seen)
	})

	t.Run("concurrent ScheduleAsync and Flush never lose wakeups", func(t *testing.T) {
		rt := NewRuntime()
		wakeCh := make(chan struct{}, 1)
		prev := rt.SetScheduler(func(_ func()) {
			select {
			case wakeCh <- struct{}{}:
			default:
			}
		})
		defer func() {
			rt.SetScheduler(prev)
			rt.Flush()
		}()

		const total = 500
		delivered := 0
		var wg sync.WaitGroup
		wg.Go(func() {
			for range total {
				rt.ScheduleAsync(func() {
					delivered++
				})
			}
		})

		// Interleave stray empty Flushes with strictly wake-driven waits (no busy-poll fallback):
		// any Dekker lost wakeup would stall <-wakeCh and fail on the deadline.
		deadline := time.After(3 * time.Second)
		for delivered < total {
			rt.Flush()
			if delivered >= total {
				break
			}
			select {
			case <-wakeCh:
				rt.Flush()
			case <-deadline:
				t.Fatalf("lost wakeup: only %d/%d ScheduleAsync callbacks delivered", delivered, total)
			}
		}
		wg.Wait()
		rt.Flush()
		assert.Equal(t, total, delivered)
	})

	t.Run("SetScheduler callback runs strictly after notification phase with all sibling Effects queued", func(t *testing.T) {
		rt := NewRuntime()
		paused := rt.NewSignal(false)
		src := rt.NewSignal(0)
		var log []string

		e1 := rt.Effect(func() {
			if src.Get() > 0 {
				log = append(log, "e1")
			}
		})
		defer e1.Destroy()
		e2 := rt.Effect(func() {
			if src.Get() > 0 {
				log = append(log, "e2")
			}
		})
		defer e2.Destroy()

		schedCalls := 0
		prev := rt.SetScheduler(func(flush func()) {
			schedCalls++
			// Must be outside inNotificationPhase: reading a Signal and synchronously invoking flush() both succeed!
			if !paused.Get() {
				flush()
			}
		})
		defer rt.SetScheduler(prev)

		assert.NotPanics(t, func() {
			src.Set(1)
		})
		assert.Equal(t, 1, schedCalls)
		assert.Equal(t, []string{"e1", "e2"}, log, "all sibling Effects must be queued before customScheduler fires")
	})

	t.Run("re-entrant ScheduleAsync during active Flush with synchronous SetScheduler never wedges dispatchPending", func(t *testing.T) {
		rt := NewRuntime()
		paused := rt.NewSignal(false)
		schedCalls := 0
		prev := rt.SetScheduler(func(flush func()) {
			schedCalls++
			if !paused.Get() {
				flush()
			}
		})
		defer func() {
			rt.SetScheduler(prev)
			rt.Flush()
		}()

		src := rt.NewSignal(0)
		asyncDelivered := 0
		ref := rt.Effect(func() {
			v := src.Get()
			if v == 1 {
				// Re-enters SetScheduler synchronously while outer Flush has flushing == true!
				rt.ScheduleAsync(func() {
					asyncDelivered++
				})
			}
		})
		defer ref.Destroy()

		src.Set(1)
		assert.Equal(t, 1, asyncDelivered)

		// Subsequent Signal.Set and ScheduleAsync MUST still fire SetScheduler (dispatchPending must not be stuck true)!
		callsBefore := schedCalls
		src.Set(2)
		assert.Greater(t, schedCalls, callsBefore, "Signal.Set after re-entrant Flush must still notify SetScheduler")

		callsBefore = schedCalls
		rt.ScheduleAsync(func() {
			asyncDelivered++
		})
		assert.Greater(t, schedCalls, callsBefore, "ScheduleAsync after re-entrant Flush must still notify SetScheduler")
		assert.Equal(t, 2, asyncDelivered)
	})

	t.Run("scheduler callbacks isolate caller Watch context, OnCleanup rejects notification phase, Computed blocks side-effect primitives, and Batch exit flushes pending effects on scheduler switch", func(t *testing.T) {
		rt := NewRuntime()
		// 1. Owner-goroutine SetScheduler triggered inside a writable Watch.Run does not subscribe Watch to scheduler signals or leak OnCleanup.
		schedFlag := rt.NewSignal(false)
		prev := rt.SetScheduler(func(_ func()) {
			_ = schedFlag.Get()
			assert.Panics(t, func() { rt.OnCleanup(func() {}) })
		})
		defer func() {
			rt.SetScheduler(prev)
			rt.Flush()
		}()

		dummySig := rt.NewSignal(0)
		dummyEff := rt.Effect(func() { _ = dummySig.Get() })
		defer dummyEff.Destroy()

		watchTrigger := rt.NewSignal(0)
		watchRuns := 0
		w := rt.CreateWatch(
			func() {
				watchRuns++
				if watchTrigger.Get() == 1 {
					dummySig.Set(1) // invokes customScheduler synchronously while activeConsumer == w!
				}
			},
			nil,
			true,
		)
		defer w.Destroy()
		w.Run()
		assert.Equal(t, 1, watchRuns)
		watchTrigger.Set(1)
		w.Run()
		assert.Equal(t, 2, watchRuns)

		// Changing schedFlag read inside SetScheduler callback must NOT mark w dirty!
		schedFlag.Set(true)
		w.Run()
		assert.Equal(t, 2, watchRuns, "writable Watch must not track signals read inside SetScheduler callback")
		rt.Flush()

		// 2. Calling OnCleanup inside CreateWatch schedule hook (notification phase) must panic rather than hijacking outer Effect!
		rt.SetScheduler(prev)
		notifSig := rt.NewSignal(0)
		notifWatch := rt.CreateWatch(
			func() { _ = notifSig.Get() },
			func(_ *Watch) {
				assert.Panics(t, func() { rt.OnCleanup(func() {}) })
			},
			false,
		)
		defer notifWatch.Destroy()
		notifWatch.Run()

		outerTrigger := rt.NewSignal(0)
		outerCleanups := 0
		outerEff := rt.Effect(func() {
			if outerTrigger.Get() == 1 {
				rt.OnCleanup(func() { outerCleanups++ })
				notifSig.Set(1)
			}
		})
		outerTrigger.Set(1)
		outerEff.Destroy()
		assert.Equal(t, 1, outerCleanups)

		// 3. Pure Computed derivations reject Effect, Flush, DestroyRef.Destroy/OnDestroy, Watch lifecycle, and SetScheduler.
		protectedRef := rt.NewDestroyRef()
		destroyedRan := false
		protectedRef.OnDestroy(func() { destroyedRan = true })

		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				_ = rt.Effect(func() {})
				return 0
			}).Get()
		})
		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				rt.Flush()
				return 0
			}).Get()
		})
		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				protectedRef.Destroy()
				return 0
			}).Get()
		})
		assert.False(t, destroyedRan, "DestroyRef.Destroy inside Computed must panic before wiping or running callbacks")
		assert.False(t, protectedRef.destroyed)

		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				_ = rt.CreateWatch(func() {}, nil, false)
				return 0
			}).Get()
		})
		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				notifWatch.Notify()
				return 0
			}).Get()
		})
		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				notifWatch.Run()
				return 0
			}).Get()
		})
		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				notifWatch.Destroy()
				return 0
			}).Get()
		})
		assert.Panics(t, func() {
			_ = rt.NewComputed(func() int {
				rt.SetScheduler(nil)
				return 0
			}).Get()
		})

		protectedRef.Destroy()
		assert.True(t, destroyedRan)

		// 4. Clearing SetScheduler inside Batch when effectActive already had pending work flushes on Batch exit.
		holdPrev := rt.SetScheduler(func(func()) {})
		bs := rt.NewSignal(0)
		bRuns := 0
		bEff := rt.Effect(func() {
			_ = bs.Get()
			bRuns++
		})
		defer bEff.Destroy()
		assert.Equal(t, 1, bRuns)

		bs.Set(1) // Queued in effectActive under no-op scheduler
		assert.Equal(t, 1, bRuns)

		rt.Batch(func() {
			rt.SetScheduler(holdPrev) // Switch back to synchronous default inside Batch without new writes
		})
		assert.Equal(t, 2, bRuns, "Batch exit must flush pre-existing pending effects after SetScheduler switch")
	})

	t.Run("notification phase protects Computed/LinkedSignal from permanent stateErrored corruption, blocks signal writes, and Watch.Notify forces post-init re-run", func(t *testing.T) {
		rt := NewRuntime()
		// 1. Reading an unset/dirty Computed or LinkedSignal during notification phase panics cleanly without running computation or bricking the node.
		src := rt.NewSignal(10)
		compRuns := 0
		comp := rt.NewComputed(func() int {
			compRuns++
			return src.Get() * 2
		})
		lsRuns := 0
		ls := rt.NewLinkedSignal(func() int {
			lsRuns++
			return src.Get() * 3
		})
		victim := rt.NewSignal(99)

		trigger := rt.NewSignal(0)
		w := rt.CreateWatch(
			func() { _ = trigger.Get() },
			func(_ *Watch) {
				assert.PanicsWithValue(t, "signals: cannot read signals during notification phase", func() {
					_ = comp.Get()
				})
				assert.PanicsWithValue(t, "signals: cannot read signals during notification phase", func() {
					_ = ls.Get()
				})
				assert.PanicsWithValue(t, "signals: cannot write to signals during notification phase", func() {
					victim.Set(123)
				})
				assert.PanicsWithValue(t, "signals: cannot write to signals during notification phase", func() {
					ls.Set(456)
				})
				assert.PanicsWithValue(t, "signals: cannot call Batch during notification phase", func() {
					rt.Batch(func() {})
				})
			},
			false,
		)
		defer w.Destroy()
		w.Run()

		trigger.Set(1)
		assert.Equal(t, 0, compRuns, "Computed must not execute during notification phase")
		assert.Equal(t, 0, lsRuns, "LinkedSignal must not execute during notification phase")
		assert.Equal(t, 99, victim.Get(), "Signal.Set during notification phase must panic before mutating value")

		// Outside notification phase, both Computed and LinkedSignal must still evaluate normally!
		assert.Equal(t, 20, comp.Get())
		assert.Equal(t, 30, ls.Get())

		// 2. Explicit Watch.Notify() after initial run forces Watch.Run() to re-execute even if no signal changed,
		//    while graph-pushed dirty notifications via unchanged Computed still skip redundant runs.
		base := rt.NewSignal(2)
		isEven := rt.NewComputed(func() bool { return base.Get()%2 == 0 })
		manualRuns := 0
		schedCount := 0
		manualW := rt.CreateWatch(
			func() {
				_ = isEven.Get()
				manualRuns++
			},
			func(_ *Watch) {
				schedCount++
			},
			false,
		)
		defer manualW.Destroy()

		manualW.Notify()
		assert.Equal(t, 1, schedCount)
		manualW.Run()
		assert.Equal(t, 1, manualRuns)

		// Graph-pushed dirty notification where intermediate Computed value does NOT change (2 -> 4, still true): skipped!
		base.Set(4)
		assert.Equal(t, 2, schedCount)
		manualW.Run()
		assert.Equal(t, 1, manualRuns)

		// Explicit manualW.Notify() with zero signal changes: MUST force manualW.Run() to execute (aligned with Angular watch.ts)!
		manualW.Notify()
		assert.Equal(t, 3, schedCount)
		manualW.Run()
		assert.Equal(t, 2, manualRuns)

		// Subsequent unnotified manualW.Run() without Notify() or signal change remains a no-op.
		manualW.Run()
		assert.Equal(t, 2, manualRuns)
	})

	t.Run("Effect constructor panic after self-write unwinds without re-running failed Effect, OnCleanup signal write clears Watch flagDirty, and schedule panic preserves sibling live DAG", func(t *testing.T) {
		rt := NewRuntime()

		// 1. Effect initial run that self-writes a read signal and panics must NOT re-execute during Batch unwind,
		//    must preserve the original panic value, and must still flush dirtied sibling Effects.
		s := rt.NewSignal(0)
		var siblingSeen []int
		sib := rt.Effect(func() {
			siblingSeen = append(siblingSeen, s.Get())
		})
		defer sib.Destroy()
		assert.Equal(t, []int{0}, siblingSeen)

		ctorRuns := 0
		assert.PanicsWithValue(t, "ctor boom", func() {
			_ = rt.Effect(func() {
				ctorRuns++
				_ = s.Get()
				s.Update(func(v int) int { return v + 1 })
				panic("ctor boom")
			})
		})
		assert.Equal(t, 1, ctorRuns, "failed Effect constructor must not re-run during Batch unwind")
		assert.Equal(t, []int{0, 1}, siblingSeen, "sibling Effect dirtied before panic must still flush")

		// 2. Watch.Run where OnCleanup mutates a tracked signal must clear flagDirty before fn() runs
		//    so subsequent changes to new dependencies still schedule the Watch.
		wSig := rt.NewSignal(0)
		otherSig := rt.NewSignal(10)
		dirtySet := map[*Watch]struct{}{}
		var cw *Watch
		cw = rt.CreateWatch(
			func() {
				if wSig.Get() == 0 {
					rt.OnCleanup(func() {
						wSig.Set(2)
					})
				} else {
					_ = otherSig.Get()
				}
			},
			func(dw *Watch) {
				dirtySet[dw] = struct{}{}
			},
			false,
		)
		defer cw.Destroy()
		cw.Run()

		wSig.Set(1)
		assert.Len(t, dirtySet, 1)
		for dw := range dirtySet {
			dw.Run()
			delete(dirtySet, dw)
		}
		assert.False(t, cw.hasFlag(flagDirty), "Watch must not remain flagDirty after fn() observed post-cleanup state")

		otherSig.Set(20)
		assert.Len(t, dirtySet, 1, "subsequent dependency change must still notify Watch")

		// 3. Read-only CreateWatch direct signal write reports read-only watch panic message.
		roWatch := rt.CreateWatch(func() {
			otherSig.Set(99)
		}, nil, false)
		defer roWatch.Destroy()
		assert.PanicsWithValue(t, "signals: cannot write to signals within a read-only watch", func() {
			roWatch.Run()
		})

		// 4. If a CreateWatch schedule callback panics mid-notification, remaining sibling live Computed and Effect
		//    nodes must still be marked dirty so they never serve permanently stale cached values after recovery.
		root := rt.NewSignal(1)
		badWatch := rt.CreateWatch(
			func() { _ = root.Get() },
			func(_ *Watch) { panic("schedule exploded") },
			false,
		)
		defer badWatch.Destroy()
		badWatch.Run()

		liveComp := rt.NewComputed(func() int { return root.Get() * 10 })
		var liveEffSeen []int
		liveEff := rt.Effect(func() {
			liveEffSeen = append(liveEffSeen, liveComp.Get())
		})
		defer liveEff.Destroy()
		assert.Equal(t, []int{10}, liveEffSeen)

		assert.PanicsWithValue(t, "schedule exploded", func() {
			root.Set(5)
		})
		assert.Equal(t, 50, liveComp.Get(), "sibling live Computed must not serve stale cached value after schedule panic")
		rt.Flush()
		assert.Equal(t, []int{10, 50}, liveEffSeen, "sibling Effect must still be enqueued and flush after schedule panic")
	})

	t.Run("concurrent ScheduleAsync and SetScheduler switches never wedge dispatch or drop wakeups", func(t *testing.T) {
		rt := NewRuntime()
		wakeA := make(chan struct{}, 1)
		wakeB := make(chan struct{}, 1)
		schedA := func(_ func()) {
			select {
			case wakeA <- struct{}{}:
			default:
			}
		}
		schedB := func(_ func()) {
			select {
			case wakeB <- struct{}{}:
			default:
			}
		}
		rt.SetScheduler(schedA)

		const total = 400
		delivered := 0
		var wg sync.WaitGroup
		wg.Go(func() {
			for range total {
				rt.ScheduleAsync(func() {
					delivered++
				})
			}
		})

		sig := rt.NewSignal(0)
		eff := rt.Effect(func() { _ = sig.Get() })
		defer eff.Destroy()

		deadline := time.After(3 * time.Second)
		useB := false
		for delivered < total {
			useB = !useB
			activeWake := wakeA
			if useB {
				rt.Batch(func() {
					rt.SetScheduler(schedB)
					sig.Update(func(v int) int { return v + 1 })
				})
				activeWake = wakeB
			} else {
				rt.SetScheduler(schedA)
			}
			rt.Flush()
			if delivered >= total {
				break
			}
			select {
			case <-activeWake:
				rt.Flush()
			case <-wakeA:
				rt.Flush()
			case <-wakeB:
				rt.Flush()
			case <-deadline:
				t.Fatalf("scheduler switch race wedged wakeup: %d/%d delivered", delivered, total)
			}
		}
		wg.Wait()
		rt.Flush()
		assert.Equal(t, total, delivered)
	})

	t.Run("schedule panic does not silence sibling CreateWatch, sibling Destroy in schedule notifies 3rd watch, Effect unwinds on Batch exit-flush panic, and recursive ScheduleAsync hits loop guard", func(t *testing.T) {
		rt := NewRuntime()

		// 1. Sibling custom CreateWatch (both direct and via intermediate Computed) must NOT be silenced after another Watch panics in schedule.
		s := rt.NewSignal(0)
		mid := rt.NewComputed(func() int { return s.Get() * 2 })
		panicFirst := true
		w1 := rt.CreateWatch(
			func() { _ = s.Get() },
			func(_ *Watch) {
				if panicFirst {
					panic("w1 schedule boom")
				}
			},
			false,
		)
		defer w1.Destroy()

		directNotifs := 0
		wDirect := rt.CreateWatch(
			func() { _ = s.Get() },
			func(_ *Watch) { directNotifs++ },
			false,
		)
		defer wDirect.Destroy()

		viaCompNotifs := 0
		wViaComp := rt.CreateWatch(
			func() { _ = mid.Get() },
			func(_ *Watch) { viaCompNotifs++ },
			false,
		)
		defer wViaComp.Destroy()

		w1.Run()
		wDirect.Run()
		wViaComp.Run()

		assert.PanicsWithValue(t, "w1 schedule boom", func() { s.Set(1) })
		panicFirst = false

		s.Set(2)
		assert.Equal(t, 1, directNotifs, "direct sibling CreateWatch must still receive schedule notifications after w1 panic")
		assert.Equal(t, 1, viaCompNotifs, "computed-mediated CreateWatch must still receive schedule notifications after w1 panic")

		// Also test when BOTH panicking wMid1 and healthy wMid2 are downstream of the SAME Computed (s -> mid2 -> {wMid1, wMid2})!
		sMid := rt.NewSignal(0)
		mid2 := rt.NewComputed(func() int { return sMid.Get() * 3 })
		panicMid := true
		wMid1Notifs, wMid2Notifs := 0, 0
		wMid1 := rt.CreateWatch(
			func() { _ = mid2.Get() },
			func(_ *Watch) {
				if panicMid {
					panic("wMid1 boom")
				}
				wMid1Notifs++
			},
			false,
		)
		defer wMid1.Destroy()
		wMid2 := rt.CreateWatch(
			func() { _ = mid2.Get() },
			func(_ *Watch) { wMid2Notifs++ },
			false,
		)
		defer wMid2.Destroy()
		wMid1.Run()
		wMid2.Run()

		assert.PanicsWithValue(t, "wMid1 boom", func() { sMid.Set(1) })
		panicMid = false
		sMid.Set(2)
		assert.Equal(t, 1, wMid1Notifs, "panicking watch wMid1 itself must not remain wedged flagDirty after schedule panic")
		assert.Equal(t, 1, wMid2Notifs, "sibling watch wMid2 behind shared Computed mid2 must not be silenced after wMid1 schedule panic")

		// Also test OnCleanup panic when consumerPollProducersForChange short-circuited on firstDep before polling second Computed dep.
		firstDep := rt.NewSignal(0)
		compSrc := rt.NewSignal(10)
		compDep := rt.NewComputed(func() int { return compSrc.Get() * 2 })
		failCleanupOnce := true
		var firewallLog []int
		fwEff := rt.Effect(func() {
			v := firstDep.Get() + compDep.Get()
			firewallLog = append(firewallLog, v)
			rt.OnCleanup(func() {
				if failCleanupOnce {
					failCleanupOnce = false
					panic("cleanup firewall boom")
				}
			})
		})
		defer fwEff.Destroy()
		assert.Equal(t, []int{20}, firewallLog)

		assert.PanicsWithValue(t, "cleanup firewall boom", func() {
			rt.Batch(func() {
				firstDep.Set(1)
				compSrc.Set(20)
			})
		})
		// Now mutate ONLY compSrc: compDep must NOT be wedged as a dirty firewall!
		compSrc.Set(30)
		assert.Equal(t, []int{20, 61}, firewallLog, "Effect must still be notified via compDep after recovered OnCleanup panic")

		// 2. wA destroying next sibling wB inside schedule must NOT skip 3rd sibling wC, and Notify/Cleanup panic in notification phase.
		sig3 := rt.NewSignal(0)
		var wA, wB, wC *Watch
		wCNotified := 0
		wA = rt.CreateWatch(
			func() { _ = sig3.Get() },
			func(_ *Watch) {
				assert.PanicsWithValue(t, "signals: cannot call Watch.Notify during notification phase", func() {
					wC.Notify()
				})
				assert.PanicsWithValue(t, "signals: cannot call Watch.Cleanup during notification phase", func() {
					wC.Cleanup()
				})
				wB.Destroy()
			},
			false,
		)
		defer wA.Destroy()
		wB = rt.CreateWatch(func() { _ = sig3.Get() }, func(_ *Watch) {}, false)
		defer wB.Destroy()
		wC = rt.CreateWatch(func() { _ = sig3.Get() }, func(_ *Watch) { wCNotified++ }, false)
		defer wC.Destroy()

		wA.Run()
		wB.Run()
		wC.Run()
		sig3.Set(1)
		assert.Equal(t, 1, wCNotified, "destroying next sibling wB inside wA.schedule must still notify 3rd sibling wC")

		// Also verify multi-destroy in schedule: wM1 destroying earlier sibling wM0, itself wM1, and next sibling wM2 still notifies wM3!
		sig4 := rt.NewSignal(0)
		var wM0, wM1, wM2, wM3 *Watch
		wM0Notifs, wM3Notifs := 0, 0
		wM0 = rt.CreateWatch(func() { _ = sig4.Get() }, func(_ *Watch) { wM0Notifs++ }, false)
		defer wM0.Destroy()
		wM1 = rt.CreateWatch(
			func() { _ = sig4.Get() },
			func(_ *Watch) {
				wM0.Destroy()
				wM1.Destroy()
				wM2.Destroy()
			},
			false,
		)
		defer wM1.Destroy()
		wM2 = rt.CreateWatch(func() { _ = sig4.Get() }, func(_ *Watch) { t.Fatal("destroyed wM2 must not be notified") }, false)
		defer wM2.Destroy()
		wM3 = rt.CreateWatch(func() { _ = sig4.Get() }, func(_ *Watch) { wM3Notifs++ }, false)
		defer wM3.Destroy()

		wM0.Run()
		wM1.Run()
		wM2.Run()
		wM3.Run()
		sig4.Set(1)
		assert.Equal(t, 1, wM0Notifs)
		assert.Equal(t, 1, wM3Notifs, "destroying prev, self, and next siblings inside schedule must still notify trailing sibling wM3")

		// Also verify DestroyRef.Destroy preserves first teardown panic even if Batch exit-flush triggers an external Effect panic.
		extSig := rt.NewSignal(0)
		extPanicEff := rt.Effect(func() {
			if extSig.Get() == 1 {
				panic("external flush panic")
			}
		})
		defer extPanicEff.Destroy()
		dOrder := rt.NewDestroyRef()
		dOrder.OnDestroy(func() {
			extSig.Set(1) // queues external flush panic for Batch exit
		})
		dOrder.OnDestroy(func() {
			panic("first teardown panic")
		})
		assert.PanicsWithValue(t, "first teardown panic", func() {
			dOrder.Destroy()
		})
		extSig.Set(0)
		rt.Flush()

		// 3. Effect whose initial Run succeeds while Batch exit-flush panics on another Effect must destroy itself cleanly (no zombie leak).
		upstream := rt.NewSignal(0)
		bombSig := rt.NewSignal(0)
		bombEff := rt.Effect(func() {
			if bombSig.Get() == 1 {
				panic("sibling flush boom")
			}
		})
		defer bombEff.Destroy()

		dRef := rt.NewDestroyRef()
		defer dRef.Destroy()
		zombieRuns := 0
		zombieCleanups := 0
		assert.PanicsWithValue(t, "sibling flush boom", func() {
			_ = rt.Effect(func() {
				zombieRuns++
				_ = upstream.Get()
				rt.OnCleanup(func() { zombieCleanups++ })
				bombSig.Set(1)
			}, EffectOptions{DestroyRef: dRef})
		})
		assert.Equal(t, 1, zombieRuns)
		assert.Equal(t, 1, zombieCleanups, "unreturned Effect must run cleanup and detach when Batch exit-flush panics")
		bombSig.Set(0)
		upstream.Set(42)
		assert.Equal(t, 1, zombieRuns, "unreturned Effect must not survive as a zombie subscriber")

		// 4. Recursive self-requeueing ScheduleAsync without dirty Effects must hit maxFlushIterations instead of hanging.
		rtLoop := NewRuntime()
		var selfAsync func()
		selfAsync = func() {
			rtLoop.ScheduleAsync(selfAsync)
		}
		rtLoop.ScheduleAsync(selfAsync)
		assert.PanicsWithError(t, "signals: possible infinite effect update loop detected", func() {
			rtLoop.Flush()
		})
	})
}
