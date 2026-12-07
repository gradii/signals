//go:build !race && !sigdebug

package signals

// BindGoroutine pins debug single-goroutine ownership checks to the calling goroutine (no-op in production builds).
func BindGoroutine() {}

// UnbindGoroutine clears explicit debug goroutine pinning (no-op in production builds).
func UnbindGoroutine() {}

func checkGoroutine(op, debugName string) {}
func enterGoroutine(op, debugName string) {}
func leaveGoroutine()                     {}
func enterResourceLoaderDebug()           {}
func leaveResourceLoaderDebug()           {}
