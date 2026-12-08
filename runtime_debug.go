//go:build race || sigdebug

package signals

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// Debug/race package-level trackers:
// - activeLoaderGIDs tracks goroutines currently executing a Resource background loader so any
//   accidental reactive access inside a loader is caught immediately;
// - contractPanicsByGID records contract panics thrown while a Resource params() or loader()
//   evaluation is on stack so Resource recovery re-panics contract violations instead of wrapping
//   them into ResourceError.
var (
	activeLoaderCount   atomic.Int64
	activeLoaderGIDs    sync.Map // map[uint64]struct{}
	activeFatalCatchers atomic.Int64
	contractPanicsByGID sync.Map // map[uint64]string
	gidBufPool          = make(chan *[64]byte, 64)
)

const (
	ownerGIDBits = 44
	ownerGIDMask = (uint64(1) << ownerGIDBits) - 1
)

func getGIDBuf() *[64]byte {
	select {
	case b := <-gidBufPool:
		return b
	default:
		return new([64]byte)
	}
}

func putGIDBuf(b *[64]byte) {
	select {
	case gidBufPool <- b:
	default:
	}
}

type runtimeDebugState struct {
	ownerGID              atomic.Uint64
	activeOwner           atomic.Uint64
	ownerCheck            func() bool
	allowRotation         bool
	computedDepth         int
	inResourceParamsDepth int
	hookScope             string
	readOnlyHook          bool
}

// Runtime is the debug/race-instrumented single-goroutine reactive dependency graph and effect scheduler.
//
// By default (RuntimeOptions.OwnerCheck == nil), the first goroutine that invokes any reactive
// operation on a Runtime is automatically and permanently locked in as its sole legal owner.
// When RuntimeOptions.OwnerCheck is configured (e.g., signals.SerialGoroutines or a custom OS
// main-thread predicate, as well as automatically on single-threaded js/wasm), different goroutines
// may execute serially while concurrent overlapping access and Resource loader access remain forbidden.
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

	hasInbox       atomic.Bool
	inboxMu        sync.Mutex
	asyncScheduler func(flush func())
	inboxActive    []func()
	inboxSpare     []func()

	debug runtimeDebugState
}

// NewRuntime creates a new isolated reactive Runtime instance with full debug/race contract guards active.
func NewRuntime(options ...RuntimeOptions) *Runtime {
	checkNotInLoader("NewRuntime", "")
	var opts RuntimeOptions
	if len(options) > 0 {
		opts = options[0]
	}
	rt := &Runtime{
		graphEpoch:      1,
		customScheduler: opts.Scheduler,
		asyncScheduler:  opts.Scheduler,
	}
	if opts.OwnerCheck != nil || runtime.GOARCH == "wasm" {
		rt.debug.allowRotation = true
		rt.debug.ownerCheck = opts.OwnerCheck
	}
	rt.schedGen.Store(1)
	rt.flushFn = rt.Flush
	return rt
}

func (rt *Runtime) mustNotBeNil() {
	if rt == nil {
		panicContract("signals: Runtime cannot be nil")
	}
}

func panicContract(msg string) {
	if activeFatalCatchers.Load() > 0 {
		if gid := currentGID(); gid > 0 {
			contractPanicsByGID.Store(gid, msg)
		}
	}
	panic(msg)
}

func (rt *Runtime) panicContract(msg string) {
	panicContract(msg)
}

func consumeDebugFatal(rec any, gid uint64) bool {
	if _, ok := rec.(*CrossGoroutineError); ok {
		return true
	}
	if gid > 0 {
		if recorded, ok := contractPanicsByGID.LoadAndDelete(gid); ok {
			if s, isStr := rec.(string); isStr && s == recorded {
				return true
			}
		}
	}
	return false
}

func currentGID() uint64 {
	bufp := getGIDBuf()
	n := runtime.Stack(bufp[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) {
		putGIDBuf(bufp)
		return 0
	}
	var id uint64
	for i := len(prefix); i < n; i++ {
		ch := bufp[i]
		if ch < '0' || ch > '9' {
			break
		}
		id = id*10 + uint64(ch-'0')
	}
	putGIDBuf(bufp)
	return id
}

func checkNotInLoader(op, debugName string) uint64 {
	gid := currentGID()
	if gid == 0 {
		return 0
	}
	if activeLoaderCount.Load() > 0 {
		if _, inLoader := activeLoaderGIDs.Load(gid); inLoader {
			panic(&CrossGoroutineError{
				Op:         op,
				DebugName:  debugName,
				CurrentGID: gid,
				InLoader:   true,
			})
		}
	}
	return gid
}

func (rt *Runtime) verifyOwnerPolicy(op, debugName string) uint64 {
	gid := checkNotInLoader(op, debugName)
	if rt.debug.ownerCheck != nil && !rt.debug.ownerCheck() {
		panic(&CrossGoroutineError{
			Op:               op,
			DebugName:        debugName,
			CurrentGID:       gid,
			OwnerCheckFailed: true,
		})
	}
	if gid == 0 {
		return 0
	}
	if !rt.debug.allowRotation {
		owner := rt.debug.ownerGID.Load()
		if owner == gid {
			return gid
		}
		if owner == 0 {
			if rt.debug.ownerGID.CompareAndSwap(0, gid) {
				return gid
			}
			owner = rt.debug.ownerGID.Load()
			if owner == gid {
				return gid
			}
		}
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   owner,
			CurrentGID: gid,
		})
	}
	return gid
}

func (rt *Runtime) checkGoroutine(op, debugName string) {
	gid := rt.verifyOwnerPolicy(op, debugName)
	if gid == 0 || !rt.debug.allowRotation {
		return
	}
	if cur := rt.debug.activeOwner.Load(); cur != 0 {
		if owner := cur & ownerGIDMask; owner != 0 && owner != gid {
			panic(&CrossGoroutineError{
				Op:         op,
				DebugName:  debugName,
				OwnerGID:   owner,
				CurrentGID: gid,
			})
		}
	}
}

func (rt *Runtime) enterGoroutine(op, debugName string) {
	gid := rt.verifyOwnerPolicy(op, debugName)
	if gid == 0 || !rt.debug.allowRotation {
		return
	}
	for {
		cur := rt.debug.activeOwner.Load()
		owner := cur & ownerGIDMask
		if owner != 0 && owner != gid {
			panic(&CrossGoroutineError{
				Op:         op,
				DebugName:  debugName,
				OwnerGID:   owner,
				CurrentGID: gid,
			})
		}
		next := (((cur >> ownerGIDBits) + 1) << ownerGIDBits) | gid
		if rt.debug.activeOwner.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (rt *Runtime) leaveGoroutine() {
	if !rt.debug.allowRotation {
		return
	}
	for {
		cur := rt.debug.activeOwner.Load()
		depth := cur >> ownerGIDBits
		if depth == 0 {
			return
		}
		var next uint64
		if depth > 1 {
			next = ((depth - 1) << ownerGIDBits) | (cur & ownerGIDMask)
		}
		if rt.debug.activeOwner.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (rt *Runtime) withHookScope(scope string, readOnly bool, fn func()) {
	prevConsumer := rt.setActiveConsumer(nil)
	prevScope := rt.debug.hookScope
	prevRO := rt.debug.readOnlyHook
	rt.debug.hookScope = scope
	if readOnly {
		rt.debug.readOnlyHook = true
	}
	defer func() {
		rt.debug.hookScope = prevScope
		rt.debug.readOnlyHook = prevRO
		rt.setActiveConsumer(prevConsumer)
	}()
	fn()
}
