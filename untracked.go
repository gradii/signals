package signals

// Untrack executes fn without tracking reactive dependencies and returns its result
// (aligned with Angular's untracked.ts).
func Untrack[T any](fn func() T) T {
	checkGoroutine("Untrack", "")
	prev := setActiveConsumer(nil)
	defer setActiveConsumer(prev)
	return fn()
}

// UntrackDo executes a void callback fn without tracking reactive dependencies.
func UntrackDo(fn func()) {
	checkGoroutine("UntrackDo", "")
	prev := setActiveConsumer(nil)
	defer setActiveConsumer(prev)
	fn()
}
