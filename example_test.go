package signals_test

import (
	"context"
	"fmt"
	"slices"

	"github.com/gradii/signals"
)

func ExampleNewRuntime() {
	rt := signals.NewRuntime()
	rt.BindGoroutine()
	defer rt.UnbindGoroutine()

	count := rt.NewSignal(1)
	double := rt.NewComputed(func() int {
		return count.Get() * 2
	})

	ref := rt.Effect(func() {
		fmt.Println("double =", double.Get())
	})
	defer ref.Destroy()

	count.Set(5)
	// Output:
	// double = 2
	// double = 10
}

func ExampleRuntime_NewSignal() {
	rt := signals.NewRuntime()
	count := rt.NewSignal(1)
	readonly := count.AsReadonly()

	fmt.Println(readonly.Get())
	count.Set(5)
	count.Update(func(v int) int { return v + 10 })
	fmt.Println(readonly.Get())
	// Output:
	// 1
	// 15
}

func ExampleRuntime_NewComputed() {
	rt := signals.NewRuntime()
	firstName := rt.NewSignal("Ada")
	lastName := rt.NewSignal("Lovelace")

	fullName := rt.NewComputed(func() string {
		return firstName.Get() + " " + lastName.Get()
	})

	fmt.Println(fullName.Get())
	firstName.Set("Grace")
	lastName.Set("Hopper")
	fmt.Println(fullName.Get())
	// Output:
	// Ada Lovelace
	// Grace Hopper
}

func ExampleRuntime_NewLinkedSignalWithPrev() {
	rt := signals.NewRuntime()
	options := rt.NewSignal([]string{"low", "medium", "high"})

	selected := rt.NewLinkedSignalWithPrev(
		options.Get,
		func(opts []string, prev *signals.LinkedPrevious[[]string, string]) string {
			if prev != nil && slices.Contains(opts, prev.Value) {
				return prev.Value
			}
			return opts[0]
		},
	)

	fmt.Println(selected.Get())
	selected.Set("high")
	fmt.Println(selected.Get())

	// Upstream options change, but "high" is still valid so selection is preserved.
	options.Set([]string{"medium", "high", "ultra"})
	fmt.Println(selected.Get())

	// Upstream options drop "high", so selection resets to opts[0].
	options.Set([]string{"auto", "manual"})
	fmt.Println(selected.Get())
	// Output:
	// low
	// high
	// high
	// auto
}

func ExampleRuntime_Effect() {
	rt := signals.NewRuntime()
	destroyRef := rt.NewDestroyRef()
	defer destroyRef.Destroy()

	step := rt.NewSignal(1)

	rt.Effect(func() {
		v := step.Get()
		fmt.Printf("run: %d\n", v)
		rt.OnCleanup(func() {
			fmt.Printf("cleanup: %d\n", v)
		})
	}, signals.EffectOptions{DestroyRef: destroyRef})

	step.Set(2)
	// Output:
	// run: 1
	// cleanup: 1
	// run: 2
	// cleanup: 2
}

func ExampleRuntime_Batch() {
	rt := signals.NewRuntime()
	a := rt.NewSignal(1)
	b := rt.NewSignal(10)

	ref := rt.Effect(func() {
		fmt.Println("sum =", a.Get()+b.Get())
	})
	defer ref.Destroy()

	rt.Batch(func() {
		a.Set(2)
		b.Set(20)
	})
	// Output:
	// sum = 11
	// sum = 22
}

func ExampleRuntime_Untrack() {
	rt := signals.NewRuntime()
	tracked := rt.NewSignal(2)
	factor := rt.NewSignal(10)

	product := rt.NewComputed(func() int {
		return tracked.Get() * rt.Untrack(factor.Get)
	})

	fmt.Println(product.Get())
	factor.Set(100) // Does not mark product dirty because factor was untracked.
	fmt.Println(product.Get())
	tracked.Set(3) // Recomputes product and now sees factor == 100.
	fmt.Println(product.Get())
	// Output:
	// 20
	// 20
	// 300
}

func ExampleRuntime_ScheduleAsync() {
	wake := make(chan struct{}, 1)
	rt := signals.NewRuntime(signals.RuntimeOptions{
		Scheduler: func(_ func()) {
			select {
			case wake <- struct{}{}:
			default:
			}
		},
	})

	status := rt.NewSignal("idle")
	ref := rt.Effect(func() {
		fmt.Println("status:", status.Get())
	})
	defer ref.Destroy()

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Safe from any background goroutine: enqueues mutation for rt's owning goroutine Flush().
		rt.ScheduleAsync(func() {
			status.Set("completed")
		})
	}()

	<-done
	<-wake
	rt.Flush()
	// Output:
	// status: idle
	// status: completed
}

func ExampleRuntime_NewResource() {
	wake := make(chan struct{}, 1)
	rt := signals.NewRuntime(signals.RuntimeOptions{
		Scheduler: func(_ func()) {
			select {
			case wake <- struct{}{}:
			default:
			}
		},
	})

	userID := rt.NewSignal(7)
	user := rt.NewResource(
		userID.Get,
		func(ctx context.Context, id int) (string, error) {
			return fmt.Sprintf("User#%d", id), nil
		},
		signals.ResourceOptions[string]{DefaultValue: "loading"},
	)
	defer user.Destroy()

	fmt.Println(user.Status(), user.Value())
	for user.IsLoading() {
		<-wake
		rt.Flush()
	}
	fmt.Println(user.Status(), user.Value())
	// Output:
	// loading loading
	// resolved User#7
}
