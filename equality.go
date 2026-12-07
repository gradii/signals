package signals

import "reflect"

// EqualFn compares two signal values and reports whether they should be treated as equal.
type EqualFn[T any] func(a, b T) bool

func evalNodeEqual[T any](p *producerNode, eq EqualFn[T], a, b T) bool {
	if eq != nil {
		prev := setActiveConsumer(nil)
		defer setActiveConsumer(prev)
		return eq(a, b)
	}
	if p.hasFlag(flagComparable) {
		return any(a) == any(b)
	}
	return defaultFallbackEqual(a, b)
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
		return a == b
	}

	return reflect.DeepEqual(a, b)
}
