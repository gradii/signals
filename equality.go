//go:build !race && !sigdebug

package signals

import (
	"reflect"
	"unsafe"
)

// evalNodeEqual evaluates equality on node p without tracking reactive reads inside custom comparators
// (aligned with Angular's primitives/signals/src/equality.ts + untracked comparator evaluation).
func evalNodeEqual[T any](p *producerNode, eq EqualFn[T], a, b T) bool {
	if eq != nil {
		prev := p.rt.setActiveConsumer(nil)
		defer p.rt.setActiveConsumer(prev)
		return eq(a, b)
	}
	if p.hasFlag(flagComparable) {
		return comparableEqualWithFlag(p.hasFlag(flagFloat), a, b)
	}
	return defaultFallbackEqual(a, b)
}

// comparableEqualWithFlag matches Go's `==` on strictly comparable types in O(1) with zero reflection,
// while also treating IEEE-754 float32/float64 NaN values (including defined float types) as equal to NaN,
// aligned with Angular's Object.is in defaultEquals.
func comparableEqualWithFlag[T any](isFloat bool, a, b T) bool {
	if any(a) == any(b) {
		return true
	}
	if !isFloat {
		return false
	}
	if unsafe.Sizeof(a) == 8 {
		av := *(*float64)(unsafe.Pointer(&a))
		bv := *(*float64)(unsafe.Pointer(&b))
		return av != av && bv != bv
	}
	av := *(*float32)(unsafe.Pointer(&a))
	bv := *(*float32)(unsafe.Pointer(&b))
	return av != av && bv != bv
}

func typeComparabilityFlags[T any]() nodeFlags {
	t := reflect.TypeFor[T]()
	if !isStrictlyComparable(t) {
		return flagNone
	}
	k := t.Kind()
	if k == reflect.Float32 || k == reflect.Float64 {
		return flagComparable | flagFloat
	}
	return flagComparable
}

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
