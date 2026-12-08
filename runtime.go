//go:build !race && !sigdebug

package signals

import (
	"sync"
	"sync/atomic"
)

// Runtime is an isolated, single-goroutine, lock-free reactive dependency graph and effect scheduler
// encapsulating the module-level reactive state of Angular's packages/core/primitives/signals/src/graph.ts
// and packages/core/src/render3/reactivity/root_effect_scheduler.ts.
type Runtime struct {
	activeConsumer      *consumerNode
	executingWatch      *Watch
	customScheduler     func(flush func())
	flushFn             func()
	graphEpoch          uint64
	batchDepth          int
	nextTrackID         uint32
	activeTrackID       uint32
	trackIDWrapped      bool
	inNotificationPhase bool
	batchDirty          bool
	scheduled           bool
	flushing            bool
	schedGen            atomic.Uint64
	dispatchedGen       atomic.Uint64

	effectActive []*Watch
	effectSpare  []*Watch

	// Async delivery inbox (the ONLY mutex in Runtime; untouched when hasInbox is false).
	hasInbox       atomic.Bool
	inboxMu        sync.Mutex
	asyncScheduler func(flush func())
	inboxActive    []func()
	inboxSpare     []func()
}

// NewRuntime creates a new isolated reactive Runtime instance.
func NewRuntime(options ...RuntimeOptions) *Runtime {
	var opts RuntimeOptions
	if len(options) > 0 {
		opts = options[0]
	}
	rt := &Runtime{
		graphEpoch:      1,
		customScheduler: opts.Scheduler,
		asyncScheduler:  opts.Scheduler,
	}
	rt.schedGen.Store(1)
	rt.flushFn = rt.Flush
	return rt
}

// BindGoroutine pins the calling goroutine as the owner of this Runtime in debug/race builds.
// In production builds it is a zero-cost no-op.
func (rt *Runtime) BindGoroutine() {}

// UnbindGoroutine clears a previously pinned owner goroutine on this Runtime in debug/race builds.
// In production builds it is a zero-cost no-op.
func (rt *Runtime) UnbindGoroutine() {}
