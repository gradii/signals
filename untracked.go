package signals

// Untrack executes fn without tracking reactive dependencies on this Runtime and returns its result
// (aligned with Angular's untracked.ts).
func (rt *Runtime) Untrack[T any](fn func() T) T {
	rt.mustNotBeNil()
	if fn == nil {
		panic("signals: Untrack fn cannot be nil")
	}
	rt.enterGoroutine("Runtime.Untrack", "")
	defer rt.leaveGoroutine()
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	return fn()
}

// UntrackDo executes a void callback fn without tracking reactive dependencies on this Runtime.
func (rt *Runtime) UntrackDo(fn func()) {
	rt.mustNotBeNil()
	if fn == nil {
		panic("signals: UntrackDo fn cannot be nil")
	}
	rt.enterGoroutine("Runtime.UntrackDo", "")
	defer rt.leaveGoroutine()
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	fn()
}
