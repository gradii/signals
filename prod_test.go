//go:build !race && !sigdebug

package signals

import (
	"context"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type prodStringerFunc func() string

func (f prodStringerFunc) String() string { return f() }

// TestProdModulesBehavior verifies L1 production-build invariants across all 11 production modules
// (compiled when neither -race nor -tags=sigdebug is enabled; see docs/design-boundaries.zh-CN.md).
func TestProdModulesBehavior(t *testing.T) {
	t.Run("production Runtime carries zero debug fields and stays within compact size budget", func(t *testing.T) {
		if unsafe.Sizeof(uintptr(0)) == 8 {
			assert.LessOrEqual(t, unsafe.Sizeof(Runtime{}), uintptr(216), "production Runtime must omit runtimeDebugState")
		}
	})

	t.Run("production Runtime carries zero goroutine-tracking overhead and ignores RuntimeOptions.OwnerCheck", func(t *testing.T) {
		ownerCheckCalled := false
		rt := NewRuntime(RuntimeOptions{
			OwnerCheck: func() bool {
				ownerCheckCalled = true
				return false
			},
		})

		s := rt.NewSignal(10)
		c := rt.NewComputed(func() int { return s.Get() * 2 })
		observed := 0
		eff := rt.Effect(func() {
			observed = c.Get()
		})
		defer eff.Destroy()
		assert.Equal(t, 20, observed)

		done := make(chan struct{})
		go func() {
			defer close(done)
			s.Set(25)
		}()
		<-done

		assert.Equal(t, 50, s.Get()*2)
		assert.Equal(t, 50, c.Get())
		assert.Equal(t, 50, observed)
		assert.False(t, ownerCheckCalled, "production Runtime must completely ignore RuntimeOptions.OwnerCheck")
	})

	t.Run("Computed enforces direct write blocks while Untrack switches activeConsumer directly (1:1 with Angular prod)", func(t *testing.T) {
		rt := NewRuntime()
		src := rt.NewSignal(2)
		aux := rt.NewSignal(10)

		directWrite := rt.NewComputed(func() int {
			aux.Set(99)
			return src.Get()
		})
		assert.Panics(t, func() { _ = directWrite.Get() })

		untrackedComp := rt.NewComputed(func() int {
			v := src.Get()
			rt.UntrackDo(func() {
				aux.Set(v * 100)
			})
			return v + rt.Untrack(aux.Get)
		})
		assert.Equal(t, 202, untrackedComp.Get())
		assert.Equal(t, 200, aux.Get())
	})

	t.Run("production callback hooks isolate activeConsumer without hookScope frames while preserving Watch cleanup guard", func(t *testing.T) {
		rt := NewRuntime()
		helper := rt.NewSignal(1)

		eqSig := rt.NewSignal(10, SignalOptions[int]{
			Equal: func(a, b int) bool {
				_ = helper.Get()
				return a == b
			},
		})
		ls := rt.NewLinkedSignal(func() int { return 1 }, LinkedSignalOptions[int]{
			Set: func(v int, rawSet func(int)) {
				rawSet(v + helper.Get())
			},
		})
		strSig := rt.NewSignal(prodStringerFunc(func() string {
			_ = helper.Get()
			return "sig"
		}))
		strComp := rt.NewComputed(func() prodStringerFunc {
			return func() string {
				_ = helper.Get()
				return "comp"
			}
		})
		strLS := rt.NewLinkedSignal(func() prodStringerFunc {
			return func() string {
				_ = helper.Get()
				return "ls"
			}
		})

		trigger := rt.NewSignal(0)
		runs := 0
		cleanupPanicked := false
		eff := rt.Effect(func() {
			v := trigger.Get()
			runs++
			eqSig.Set(20 + v)
			ls.Set(30 + v)
			_ = strSig.String()
			_ = strSig.AsReadonly().String()
			_ = strComp.String()
			_ = strLS.String()

			rt.OnCleanup(func() {
				defer func() {
					if recover() != nil {
						cleanupPanicked = true
					}
				}()
				rt.OnCleanup(func() {})
			})
		})
		defer eff.Destroy()
		assert.Equal(t, 1, runs)

		helper.Set(5)
		assert.Equal(t, 1, runs)

		trigger.Set(1)
		assert.Equal(t, 2, runs)
		assert.True(t, cleanupPanicked, "OnCleanup inside a Watch cleanup callback must still panic in production")
	})

	t.Run("production Resource loader converts panics into ResourceError without loader GID map traffic", func(t *testing.T) {
		done := make(chan struct{}, 1)
		rt := NewRuntime(RuntimeOptions{
			Scheduler: func(_ func()) {
				select {
				case done <- struct{}{}:
				default:
				}
			},
		})
		res := rt.NewResource(nil, func(_ context.Context, _ struct{}) (int, error) {
			panic("prod loader boom")
		})
		defer res.Destroy()

		<-done
		rt.Flush()
		assert.Equal(t, ResourceError, res.Status())
		require.Error(t, res.Error())
		assert.Contains(t, res.Error().Error(), "prod loader boom")
	})

	t.Run("all 11 production modules sustain strictly 0 allocs/op across steady-state entrypoints", func(t *testing.T) {
		rt := NewRuntime()
		s := rt.NewSignal(0, SignalOptions[int]{
			Equal: func(a, b int) bool { return a == b },
		})
		ro := s.AsReadonly()
		c := rt.NewComputed(func() int { return ro.Get() + 1 })
		ls := rt.NewLinkedSignal(
			c.Get,
			LinkedSignalOptions[int]{
				Set: func(v int, rawSet func(int)) { rawSet(v) },
			},
		)
		observed := 0
		eff := rt.Effect(func() {
			observed = ls.Get()
		})
		defer eff.Destroy()

		i := 0
		allocs := testing.AllocsPerRun(500, func() {
			i++
			rt.Batch(func() {
				s.Set(i)
				s.Update(func(v int) int { return v + 1 })
				_ = rt.Untrack(c.Get)
				rt.UntrackDo(func() { _ = ro.Get() })
				ls.Set(i * 10)
				ls.Update(func(v int) int { return v + 1 })
			})
			rt.Flush()
		})
		assert.Equal(t, 0.0, allocs, "all production entrypoints must sustain 0 allocs/op")
		assert.Equal(t, i*10+1, observed)
	})
}
