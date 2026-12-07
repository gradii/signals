package signals_test

import (
	"context"
	"fmt"
	"slices"

	"github.com/loom-go/signals"
)

func ExampleNewSignal() {
	count := signals.NewSignal(1)
	readonly := count.AsReadonly()

	fmt.Println(readonly.Get())
	count.Set(5)
	count.Update(func(v int) int { return v + 10 })
	fmt.Println(readonly.Get())
	// Output:
	// 1
	// 15
}

func ExampleNewComputed() {
	firstName := signals.NewSignal("Ada")
	lastName := signals.NewSignal("Lovelace")

	fullName := signals.NewComputed(func() string {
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

func ExampleNewLinkedSignalWithPrev() {
	options := signals.NewSignal([]string{"low", "medium", "high"})

	selected := signals.NewLinkedSignalWithPrev(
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

func ExampleEffect() {
	destroyRef := signals.NewDestroyRef()
	defer destroyRef.Destroy()

	step := signals.NewSignal(1)

	signals.Effect(func(onCleanup signals.CleanupRegisterFn) {
		v := step.Get()
		fmt.Printf("run: %d\n", v)
		onCleanup(func() {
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

func ExampleBatch() {
	a := signals.NewSignal(1)
	b := signals.NewSignal(10)

	ref := signals.Effect(func(_ signals.CleanupRegisterFn) {
		fmt.Println("sum =", a.Get()+b.Get())
	})
	defer ref.Destroy()

	signals.Batch(func() {
		a.Set(2)
		b.Set(20)
	})
	// Output:
	// sum = 11
	// sum = 22
}

func ExampleUntrack() {
	tracked := signals.NewSignal(2)
	factor := signals.NewSignal(10)

	product := signals.NewComputed(func() int {
		return tracked.Get() * signals.Untrack(factor.Get)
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

func ExampleScheduleAsync() {
	wake := make(chan struct{}, 1)
	prev := signals.SetScheduler(func(_ func()) {
		select {
		case wake <- struct{}{}:
		default:
		}
	})
	defer signals.SetScheduler(prev)

	status := signals.NewSignal("idle")
	ref := signals.Effect(func(_ signals.CleanupRegisterFn) {
		fmt.Println("status:", status.Get())
	})
	defer ref.Destroy()

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Safe from any background goroutine: enqueues mutation for main-goroutine Flush().
		signals.ScheduleAsync(func() {
			status.Set("completed")
		})
	}()

	<-done
	<-wake
	signals.Flush()
	// Output:
	// status: idle
	// status: completed
}

func ExampleNewResource() {
	wake := make(chan struct{}, 1)
	prev := signals.SetScheduler(func(_ func()) {
		select {
		case wake <- struct{}{}:
		default:
		}
	})
	defer signals.SetScheduler(prev)

	userID := signals.NewSignal(7)
	user := signals.NewResource(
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
		signals.Flush()
	}
	fmt.Println(user.Status(), user.Value())
	// Output:
	// loading loading
	// resolved User#7
}
