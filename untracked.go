package signals

// Untrack executes fn without tracking reactive dependencies and returns its result
// (aligned with Angular's untracked.ts).
func Untrack[T any](fn func() T) T {
	checkGoroutine("Untrack", "")
	prev := setActiveConsumer(nil)
	defer setActiveConsumer(prev)
	return fn()
}
