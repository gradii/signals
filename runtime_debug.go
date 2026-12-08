//go:build race || sigdebug

package signals

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// activeLoaderGIDs tracks goroutines currently executing a Resource background loader across all
// Runtimes so any accidental reactive access inside a background loader is caught immediately.
var (
	activeLoaderCount atomic.Int64
	activeLoaderGIDs  sync.Map // map[uint64]struct{}
	gidBufPool        = make(chan *[64]byte, 64)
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
	pinnedOwnerGID        atomic.Uint64
	activeOwnerGID        atomic.Uint64
	activeOwnerDepth      int
	computedDepth         int
	inResourceParamsDepth int
	hookScope             string
	readOnlyHook          bool
	lastContractPanic     string
}

// Runtime is the debug/race-instrumented single-goroutine reactive dependency graph and effect scheduler.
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

// BindGoroutine pins the calling goroutine as the exclusive legal owner of this Runtime.
func (rt *Runtime) BindGoroutine() {
	rt.mustNotBeNil()
	rt.checkGoroutine("Runtime.BindGoroutine", "")
	if runtime.GOARCH == "wasm" {
		return
	}
	if gid := currentGID(); gid > 0 {
		rt.debug.pinnedOwnerGID.Store(gid)
	}
}

// UnbindGoroutine clears a previously pinned owner goroutine on this Runtime.
func (rt *Runtime) UnbindGoroutine() {
	rt.mustNotBeNil()
	rt.checkGoroutine("Runtime.UnbindGoroutine", "")
	rt.debug.pinnedOwnerGID.Store(0)
}

func (rt *Runtime) mustNotBeNil() {
	if rt == nil {
		panic("signals: Runtime cannot be nil")
	}
}

func (rt *Runtime) panicContract(msg string) {
	rt.debug.lastContractPanic = msg
	panic(msg)
}

func (rt *Runtime) isDebugFatal(rec any) bool {
	if _, ok := rec.(*CrossGoroutineError); ok {
		return true
	}
	if s, ok := rec.(string); ok && s != "" && s == rt.debug.lastContractPanic {
		rt.debug.lastContractPanic = ""
		return true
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

func (rt *Runtime) checkGoroutine(op, debugName string) uint64 {
	gid := checkNotInLoader(op, debugName)
	if gid == 0 {
		return 0
	}
	if pinned := rt.debug.pinnedOwnerGID.Load(); pinned != 0 && pinned != gid {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   pinned,
			CurrentGID: gid,
		})
	}
	if active := rt.debug.activeOwnerGID.Load(); active != 0 && active != gid {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   active,
			CurrentGID: gid,
		})
	}
	return gid
}

func (rt *Runtime) enterGoroutine(op, debugName string) {
	gid := rt.checkGoroutine(op, debugName)
	if gid == 0 {
		return
	}
	if rt.debug.activeOwnerDepth == 0 {
		rt.debug.activeOwnerGID.Store(gid)
	}
	rt.debug.activeOwnerDepth++
}

func (rt *Runtime) leaveGoroutine() {
	if rt.debug.activeOwnerDepth <= 0 {
		return
	}
	rt.debug.activeOwnerDepth--
	if rt.debug.activeOwnerDepth == 0 {
		rt.debug.activeOwnerGID.Store(0)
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
