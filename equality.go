package signals

import (
	"reflect"
	"unsafe"
)

// EqualFn compares two signal values and reports whether they should be treated as equal.
type EqualFn[T any] func(a, b T) bool

func evalNodeEqual[T any](p *producerNode, eq EqualFn[T], a, b T) bool {
	if eq != nil {
		prevConsumer, prevWatch := p.rt.pauseReactiveContext()
		defer p.rt.resumeReactiveContext(prevConsumer, prevWatch)
		return eq(a, b)
	}
	if p.hasFlag(flagComparable) {
		return comparableEqual(a, b)
	}
	return defaultFallbackEqual(a, b)
}

// comparableEqual matches Go's `==` on strictly comparable types while also treating
// IEEE-754 float32/float64 NaN values (including defined float types) as equal to NaN,
// aligned with Angular's Object.is.
func comparableEqual[T any](a, b T) bool {
	if any(a) == any(b) {
		return true
	}
	switch av := any(a).(type) {
	case float64:
		bv := any(b).(float64)
		return av != av && bv != bv
	case float32:
		bv := any(b).(float32)
		return av != av && bv != bv
	}
	switch reflect.TypeFor[T]().Kind() {
	case reflect.Float64:
		av := *(*float64)(unsafe.Pointer(&a))
		bv := *(*float64)(unsafe.Pointer(&b))
		return av != av && bv != bv
	case reflect.Float32:
		av := *(*float32)(unsafe.Pointer(&a))
		bv := *(*float32)(unsafe.Pointer(&b))
		return av != av && bv != bv
	}
	return false
}

func isStrictlyComparableType[T any]() bool {
	return isStrictlyComparable(reflect.TypeFor[T]())
}

// isStrictlyComparable reports whether values of type t can always be compared with `==`
// without risking a runtime panic on uncomparable dynamic interface payloads.
func isStrictlyComparable(t reflect.Type) bool {
	if t == nil {
		return false
	}
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128,
		reflect.String,
		reflect.Pointer, reflect.UnsafePointer,
		reflect.Chan:
		return true
	case reflect.Array:
		return isStrictlyComparable(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if !isStrictlyComparable(t.Field(i).Type) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func defaultFallbackEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}

	aVal := reflect.ValueOf(a)
	bVal := reflect.ValueOf(b)

	aType := aVal.Type()
	if aType != bVal.Type() {
		return false
	}

	if isStrictlyComparable(aType) {
		if a == b {
			return true
		}
		if aType.Kind() == reflect.Float32 || aType.Kind() == reflect.Float64 {
			af := aVal.Float()
			bf := bVal.Float()
			return af != af && bf != bf
		}
		return false
	}

	return reflect.DeepEqual(a, b)
}
