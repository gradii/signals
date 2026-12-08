//go:build !race && !sigdebug

package signals

// 1:1 Go port of Angular's packages/core/primitives/signals/src/untracked.ts.

// Untrack executes fn without recording any signal reads on rt's active consumer and returns fn's result.
func (rt *Runtime) Untrack[T any](fn func() T) T {
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	return fn()
}

// UntrackDo executes a void function fn without recording any signal reads on rt's active consumer.
func (rt *Runtime) UntrackDo(fn func()) {
	prev := rt.setActiveConsumer(nil)
	defer rt.setActiveConsumer(prev)
	fn()
}
