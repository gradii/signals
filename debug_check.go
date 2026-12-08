//go:build race || sigdebug

package signals

import (
	"runtime"
	"sync"
	"sync/atomic"
)

var (
	activeLoaderGIDs sync.Map
	gidBufPool       = make(chan *[64]byte, 64)
)

type runtimeDebugGuard struct {
	pinnedOwnerGID   atomic.Int64
	activeOwnerGID   atomic.Int64
	activeOwnerDepth atomic.Int32
}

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

func currentGID() int64 {
	bufp := getGIDBuf()
	n := runtime.Stack(bufp[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) {
		putGIDBuf(bufp)
		return 0
	}
	var id int64
	for i := len(prefix); i < n; i++ {
		b := bufp[i]
		if b < '0' || b > '9' {
			break
		}
		id = id*10 + int64(b-'0')
	}
	putGIDBuf(bufp)
	return id
}

func enterResourceLoaderDebug() {
	if gid := currentGID(); gid > 0 {
		activeLoaderGIDs.Store(gid, struct{}{})
	}
}

func leaveResourceLoaderDebug() {
	if gid := currentGID(); gid > 0 {
		activeLoaderGIDs.Delete(gid)
	}
}

func checkNotInLoader(op string) {
	if gid := currentGID(); gid > 0 {
		if _, inLoader := activeLoaderGIDs.Load(gid); inLoader {
			panic(&CrossGoroutineError{
				Op:         op,
				CurrentGID: gid,
				InLoader:   true,
			})
		}
	}
}

// BindGoroutine pins single-goroutine ownership verification of this Runtime strictly to the calling goroutine.
// Once bound, any direct Get/Set/Update/Effect/Flush call on this Runtime from another goroutine panics with
// *CrossGoroutineError even when the bound goroutine is currently idle.
//
// On single-threaded GOOS=js GOARCH=wasm, each browser js.FuncOf event spawns a distinct Go goroutine ID;
// BindGoroutine still validates loader/active-stack exclusivity without pinning to main()'s startup GID.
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

// UnbindGoroutine clears explicit goroutine pinning on this Runtime.
// Must be called from the owning goroutine (not from a background goroutine or Resource loader).
func (rt *Runtime) UnbindGoroutine() {
	rt.mustNotBeNil()
	rt.checkGoroutine("Runtime.UnbindGoroutine", "")
	rt.debug.pinnedOwnerGID.Store(0)
}

func (rt *Runtime) checkGoroutine(op, debugName string) {
	gid := currentGID()
	if gid <= 0 {
		return
	}
	if _, inLoader := activeLoaderGIDs.Load(gid); inLoader {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			CurrentGID: gid,
			InLoader:   true,
		})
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
}

func (rt *Runtime) enterGoroutine(op, debugName string) {
	gid := currentGID()
	if gid <= 0 {
		return
	}
	if _, inLoader := activeLoaderGIDs.Load(gid); inLoader {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			CurrentGID: gid,
			InLoader:   true,
		})
	}
	if pinned := rt.debug.pinnedOwnerGID.Load(); pinned != 0 && pinned != gid {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   pinned,
			CurrentGID: gid,
		})
	}
	for {
		active := rt.debug.activeOwnerGID.Load()
		if active == 0 {
			if rt.debug.activeOwnerGID.CompareAndSwap(0, gid) {
				rt.debug.activeOwnerDepth.Store(1)
				return
			}
			continue
		}
		if active == gid {
			rt.debug.activeOwnerDepth.Add(1)
			return
		}
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   active,
			CurrentGID: gid,
		})
	}
}

func (rt *Runtime) leaveGoroutine() {
	if rt.debug.activeOwnerDepth.Add(-1) <= 0 {
		rt.debug.activeOwnerDepth.Store(0)
		rt.debug.activeOwnerGID.Store(0)
	}
}
