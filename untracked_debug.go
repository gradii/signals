//go:build race || sigdebug

package signals

// Full-defense debug/race replacement for untracked.go:
// - Guards nil Runtime and nil fn callbacks;
// - Enforces automatic single-goroutine ownership while preserving computedDepth,
//   inResourceParamsDepth, hookScope, and readOnlyHook so Untrack cannot smuggle contract violations.

func (rt *Runtime) Untrack[T any](fn func() T) T {
	rt.mustNotBeNil()
	if fn == nil {
		panicContract("signals: Untrack fn cannot be nil")
	}
	rt.enterGoroutine("Runtime.Untrack", "")
	defer rt.leaveGoroutine()
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	return fn()
}

func (rt *Runtime) UntrackDo(fn func()) {
	rt.mustNotBeNil()
	if fn == nil {
		panicContract("signals: UntrackDo fn cannot be nil")
	}
	rt.enterGoroutine("Runtime.UntrackDo", "")
	defer rt.leaveGoroutine()
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	fn()
}
