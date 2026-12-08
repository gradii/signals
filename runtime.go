package signals

import (
	"sync"
	"sync/atomic"
)

// RuntimeOptions configures optional initialization settings for a [Runtime].
type RuntimeOptions struct {
	// Scheduler, if non-nil, installs an initial custom frame/event-loop flush scheduler
	// (equivalent to calling rt.SetScheduler(opts.Scheduler) upon creation).
	//
	// Concurrency contract: when [Runtime.ScheduleAsync] or [Runtime.NewResource] is used,
	// Scheduler may be invoked from arbitrary background goroutines and therefore must be
	// goroutine-safe (for example, performing a non-blocking send on a buffered channel)
	// and must not invoke flush() synchronously on a non-owning goroutine.
	Scheduler func(flush func())
}

// Runtime is an isolated, single-goroutine, lock-free reactive dependency graph and effect scheduler.
//
// Each Runtime instance owns its entire reactive tracking state, epoch counter, dirty effect queue,
// and thread-safe async delivery inbox. Separate Runtime instances share zero mutable state and can
// execute concurrently on independent goroutines (for example in parallel tests, per-session TUI loops,
// SSR request workers, or actor goroutines) without lock contention.
//
// Within a single Runtime, all reactive reads, writes, derivations, watchers, and Flush calls belong
// to one owning goroutine; background worker goroutines communicate back to that Runtime exclusively
// via [Runtime.ScheduleAsync] or [Runtime.NewResource] / [Runtime.NewResourceWithOpt].
type Runtime struct {
	activeConsumer      *consumerNode
	executingWatch      *Watch
	customScheduler     func(flush func())
	flushFn             func()
	graphEpoch          uint64
	inComputedDepth     int
	batchDepth          int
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

	debug runtimeDebugGuard
}

// NewRuntime creates a new isolated single-goroutine reactive Runtime.
func NewRuntime(options ...RuntimeOptions) *Runtime {
	var opts RuntimeOptions
	if len(options) > 0 {
		opts = options[0]
	}
	checkNotInLoader("NewRuntime")
	rt := &Runtime{
		graphEpoch:      1,
		customScheduler: opts.Scheduler,
		asyncScheduler:  opts.Scheduler,
	}
	rt.schedGen.Store(1)
	rt.flushFn = rt.Flush
	return rt
}

func (rt *Runtime) mustNotBeNil() {
	if rt == nil {
		panic("signals: Runtime cannot be nil")
	}
}
