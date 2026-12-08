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
	computedDepth         int
	inResourceParamsDepth int
	hookScope             string
	readOnlyHook          bool
}

// Runtime is the debug/race-instrumented single-goroutine reactive dependency graph and effect scheduler.
//
// In debug/race builds (-tags=sigdebug or -race), the first goroutine that invokes any reactive
// operation on a Runtime is automatically and permanently locked in as its sole legal owner via
// atomic CAS (allowing constructor patterns where NewRuntime() is allocated on a parent goroutine
// and handed to a dedicated loop goroutine before first reactive use).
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

// checkGoroutine verifies the caller is not inside a Resource background loader and automatically
// locks the first reactive caller goroutine as the permanent owner of rt via atomic CAS.
// On single-threaded js/wasm, permanent GID pinning is skipped because syscall/js event callbacks
// execute sequentially on distinct helper goroutines while main is parked.
func (rt *Runtime) checkGoroutine(op, debugName string) {
	gid := checkNotInLoader(op, debugName)
	if gid == 0 || runtime.GOARCH == "wasm" {
		return
	}
	owner := rt.debug.ownerGID.Load()
	if owner == gid {
		return
	}
	if owner == 0 {
		if rt.debug.ownerGID.CompareAndSwap(0, gid) {
			return
		}
		owner = rt.debug.ownerGID.Load()
		if owner == gid {
			return
		}
	}
	panic(&CrossGoroutineError{
		Op:         op,
		DebugName:  debugName,
		OwnerGID:   owner,
		CurrentGID: gid,
	})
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
