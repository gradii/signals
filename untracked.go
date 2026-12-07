package signals

// Untrack executes fn without tracking reactive dependencies and returns its result
// (aligned with Angular's untracked.ts).
func Untrack[T any](fn func() T) T {
	if fn == nil {
		panic("signals: Untrack fn cannot be nil")
	}
	checkGoroutine("Untrack", "")
	prev := setActiveConsumer(nil)
	defer setActiveConsumer(prev)
	return fn()
}

// UntrackDo executes a void callback fn without tracking reactive dependencies.
func UntrackDo(fn func()) {
	if fn == nil {
		panic("signals: UntrackDo fn cannot be nil")
	}
	checkGoroutine("UntrackDo", "")
	prev := setActiveConsumer(nil)
	defer setActiveConsumer(prev)
	fn()
}
