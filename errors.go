package signals

import "fmt"

const (
	cyclePanicMsg      = "signals: Detected cycle in computations."
	maxFlushIterations = 100_000
)

// CrossGoroutineError is panicked in debug/race builds (-race or -tags=sigdebug) when a reactive
// primitive is read, written, or flushed from a goroutine other than its Runtime's owning goroutine,
// or from inside a Resource background loader goroutine.
type CrossGoroutineError struct {
	Op               string
	DebugName        string
	OwnerGID         uint64
	CurrentGID       uint64
	InLoader         bool
	OwnerCheckFailed bool
}

func (e *CrossGoroutineError) Error() string {
	target := e.Op
	if e.DebugName != "" {
		target = fmt.Sprintf("%s (%q)", e.Op, e.DebugName)
	}
	if e.InLoader {
		return fmt.Sprintf(
			"signals: illegal reactive access %s inside Resource background loader (goroutine %d); read reactive dependencies in Resource params and deliver updates via return value or ScheduleAsync",
			target, e.CurrentGID,
		)
	}
	if e.OwnerCheckFailed || e.OwnerGID == 0 {
		return fmt.Sprintf(
			"signals: illegal cross-goroutine reactive access %s from goroutine %d (rejected by RuntimeOptions.OwnerCheck); use Resource or ScheduleAsync",
			target, e.CurrentGID,
		)
	}
	return fmt.Sprintf(
		"signals: illegal cross-goroutine reactive access %s from goroutine %d (owned by goroutine %d); use Resource or ScheduleAsync",
		target, e.CurrentGID, e.OwnerGID,
	)
}

// ResourceValueError is panicked when Resource.Value() or Resource.Update() is called while
// the Resource is in ResourceError status (aligned with Angular's ResourceValueError in resource.ts).
type ResourceValueError struct {
	Err error
}

func (e *ResourceValueError) Error() string {
	return fmt.Sprintf("signals: Resource is in error state: %v", e.Err)
}

func (e *ResourceValueError) Unwrap() error {
	return e.Err
}

func wrapPanicAsError(rec any) error {
	if err, ok := rec.(error); ok {
		return err
	}
	return fmt.Errorf("%v", rec)
}
