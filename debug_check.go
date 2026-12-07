//go:build race || sigdebug

package signals

import (
	"runtime"
	"sync"
	"sync/atomic"
)

var (
	activeLoaderGIDs sync.Map
	pinnedOwnerGID   atomic.Int64
	activeOwnerGID   atomic.Int64
	activeOwnerDepth atomic.Int32
	gidBufPool       = make(chan *[64]byte, 64)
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

// BindGoroutine pins single-goroutine ownership verification strictly to the calling goroutine.
// Once bound, any direct Get/Set/Update/Effect/Flush call from another goroutine panics with *CrossGoroutineError
// even when the bound goroutine is currently idle.
func BindGoroutine() {
	if gid := currentGID(); gid > 0 {
		if _, inLoader := activeLoaderGIDs.Load(gid); inLoader {
			panic(&CrossGoroutineError{
				Op:         "BindGoroutine",
				CurrentGID: gid,
				InLoader:   true,
			})
		}
		pinnedOwnerGID.Store(gid)
	}
}

// UnbindGoroutine clears explicit goroutine pinning (useful in tests across independent test goroutines).
func UnbindGoroutine() {
	pinnedOwnerGID.Store(0)
}

func checkGoroutine(op, debugName string) {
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
	if pinned := pinnedOwnerGID.Load(); pinned != 0 && pinned != gid {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   pinned,
			CurrentGID: gid,
		})
	}
	if active := activeOwnerGID.Load(); active != 0 && active != gid {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   active,
			CurrentGID: gid,
		})
	}
}

func enterGoroutine(op, debugName string) {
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
	if pinned := pinnedOwnerGID.Load(); pinned != 0 && pinned != gid {
		panic(&CrossGoroutineError{
			Op:         op,
			DebugName:  debugName,
			OwnerGID:   pinned,
			CurrentGID: gid,
		})
	}
	for {
		active := activeOwnerGID.Load()
		if active == 0 {
			if activeOwnerGID.CompareAndSwap(0, gid) {
				activeOwnerDepth.Store(1)
				return
			}
			continue
		}
		if active == gid {
			activeOwnerDepth.Add(1)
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

func leaveGoroutine() {
	if activeOwnerDepth.Add(-1) <= 0 {
		activeOwnerDepth.Store(0)
		activeOwnerGID.Store(0)
	}
}
