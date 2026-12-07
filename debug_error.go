package signals

import "fmt"

// CrossGoroutineError is panicked in debug/race builds (`-race` or `-tags=sigdebug`) when
// single-goroutine reactive primitives are accessed directly from another goroutine or a Resource loader.
type CrossGoroutineError struct {
	Op         string
	DebugName  string
	OwnerGID   int64
	CurrentGID int64
	InLoader   bool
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
	return fmt.Sprintf(
		"signals: illegal cross-goroutine reactive access %s from goroutine %d (owned by goroutine %d); use Resource or ScheduleAsync",
		target, e.CurrentGID, e.OwnerGID,
	)
}
