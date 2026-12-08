//go:build !race && !sigdebug

package signals

type runtimeDebugGuard struct{}

// BindGoroutine pins debug single-goroutine ownership checks of this Runtime to the calling goroutine (no-op in production builds).
func (rt *Runtime) BindGoroutine() {
	rt.mustNotBeNil()
}

// UnbindGoroutine clears explicit debug goroutine pinning on this Runtime (no-op in production builds).
func (rt *Runtime) UnbindGoroutine() {
	rt.mustNotBeNil()
}

func checkNotInLoader(op string)                    {}
func (rt *Runtime) checkGoroutine(op, name string)  {}
func (rt *Runtime) enterGoroutine(op, name string)  {}
func (rt *Runtime) leaveGoroutine()                 {}
func enterResourceLoaderDebug()                     {}
func leaveResourceLoaderDebug()                     {}
