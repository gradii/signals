//go:build race || sigdebug

package signals

import "fmt"

// Debug/race replacement for api.go: adds zero-value receiver guards on ReadonlySignal and ReadonlyResource.

type EqualFn[T any] func(a, b T) bool

type ReadonlySignal[T any] struct {
	src readonlySource[T]
}

type readonlySource[T any] interface {
	Get() T
	String() string
}

func (r ReadonlySignal[T]) Get() T {
	if r.src == nil {
		panicContract("signals: cannot use zero-value ReadonlySignal; obtain via Signal.AsReadonly or LinkedSignal.AsReadonly")
	}
	return r.src.Get()
}

func (r ReadonlySignal[T]) String() string {
	if r.src == nil {
		return "[ReadonlySignal: <nil>]"
	}
	return r.src.String()
}

type RuntimeOptions struct {
	Scheduler  func(flush func())
	OwnerCheck func() bool
}

func SerialGoroutines() bool { return true }

type SignalOptions[T any] struct {
	Equal     EqualFn[T]
	DebugName string
}

type LinkedPrevious[S, D any] struct {
	Source S
	Value  D
}

type LinkedSignalOptions[D any] struct {
	Equal     EqualFn[D]
	DebugName string
	Set       func(newValue D, rawSet func(D))
}

type EffectOptions struct {
	DestroyRef *DestroyRef
	DebugName  string
}

type ResourceStatus uint8

const (
	ResourceIdle ResourceStatus = iota
	ResourceLoading
	ResourceReloading
	ResourceResolved
	ResourceError
	ResourceLocal
)

func (s ResourceStatus) String() string {
	switch s {
	case ResourceIdle:
		return "idle"
	case ResourceLoading:
		return "loading"
	case ResourceReloading:
		return "reloading"
	case ResourceResolved:
		return "resolved"
	case ResourceError:
		return "error"
	case ResourceLocal:
		return "local"
	default:
		return fmt.Sprintf("ResourceStatus(%d)", uint8(s))
	}
}

type ResourceRequest[R any] struct {
	Params         R
	PreviousStatus ResourceStatus
}

type ResourceOptions[T any] struct {
	DefaultValue T
	Equal        EqualFn[T]
	DestroyRef   *DestroyRef
	DebugName    string
}

type ReadonlyResource[T any] struct {
	h resourceReadHandle[T]
}

type resourceReadHandle[T any] interface {
	Value() T
	Get() (T, error)
	Status() ResourceStatus
	IsLoading() bool
	Error() error
	HasValue() bool
}

func (r ReadonlyResource[T]) mustInit() {
	if r.h == nil {
		panicContract("signals: cannot use zero-value ReadonlyResource; obtain via Resource.AsReadonly")
	}
}

func (r ReadonlyResource[T]) Value() T               { r.mustInit(); return r.h.Value() }
func (r ReadonlyResource[T]) Get() (T, error)        { r.mustInit(); return r.h.Get() }
func (r ReadonlyResource[T]) Status() ResourceStatus { r.mustInit(); return r.h.Status() }
func (r ReadonlyResource[T]) IsLoading() bool        { r.mustInit(); return r.h.IsLoading() }
func (r ReadonlyResource[T]) Error() error           { r.mustInit(); return r.h.Error() }
func (r ReadonlyResource[T]) HasValue() bool         { r.mustInit(); return r.h.HasValue() }
