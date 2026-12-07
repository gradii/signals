# `github.com/gradii/signals` Developer Guide & Architecture Manual

**English** | [简体中文](./guide.zh-CN.md) | [Back to README](../README.md)

`signals` is a **zero-dependency, lock-free single-goroutine, zero-steady-state-allocation (`0 allocs/op`)** fine-grained reactive state runtime for Go 1.27+. Its two-phase push-pull graph algorithm and core primitives map directly to Angular Signals (`Signal`, `Computed`, `LinkedSignal`, `Watch`/`Effect`, `DestroyRef`, `Untrack`, `Batch`/`Flush`/`SetScheduler`), augmented with `Resource` and `ScheduleAsync` to bridge Go's concurrent background goroutines safely.

---

## Table of Contents

1. [Design Philosophy & Graph Architecture](#1-design-philosophy--graph-architecture)
   - [Why a Pure Single-Goroutine Lock-Free Model](#11-why-a-pure-single-goroutine-lock-free-model)
   - [Glitch-Free Two-Phase Push-Pull Algorithm](#12-glitch-free-two-phase-push-pull-algorithm)
   - [Live vs. Non-Live Node Lifecycle & Automatic GC](#13-live-vs-non-live-node-lifecycle--automatic-gc)
2. [Core Reactive Primitives Reference](#2-core-reactive-primitives-reference)
   - [`Signal` & `ReadonlySignal`: Writable State](#21-signal--readonlysignal-writable-state)
   - [Three-Tier Equality Strategy (`EqualFn`)](#22-three-tier-equality-strategy-equalfn)
   - [`Computed`: Lazy Pure Derived Signals](#23-computed-lazy-pure-derived-signals)
   - [`LinkedSignal`: Writable Derived Signals](#24-linkedsignal-writable-derived-signals)
   - [`Effect`, `DestroyRef`, & Low-Level `CreateWatch`](#25-effect-destroyref--low-level-createwatch)
   - [`Untrack` & `UntrackDo`: Non-Reactive Reads](#26-untrack--untrackdo-non-reactive-reads)
   - [`Batch`, `Flush`, & `SetScheduler`: Coalescing & Frame Loops](#27-batch-flush--setscheduler-coalescing--frame-loops)
3. [Concurrency Model & Cross-Goroutine Patterns](#3-concurrency-model--cross-goroutine-patterns)
   - [Single-Goroutine Ownership Contract & Thread-Safety Matrix](#31-single-goroutine-ownership-contract--thread-safety-matrix)
   - [Reading Reactive State for Background Work](#32-reading-reactive-state-for-background-work)
   - [Pattern 1: `ScheduleAsync` + `SetScheduler` + `Flush` Event Loop](#33-pattern-1-scheduleasync--setscheduler--flush-event-loop)
   - [Pattern 2: `Resource` Declarative Concurrent Loaders](#34-pattern-2-resource-declarative-concurrent-loaders)
4. [Debug Single-Goroutine Ownership Guard (`-race` / `-tags=sigdebug`)](#4-debug-single-goroutine-ownership-guard--race---tagssigdebug)
5. [Memory Layout, Zero-Allocation Mechanics, & Benchmarks](#5-memory-layout-zero-allocation-mechanics--benchmarks)
6. [Common Pitfalls & FAQ](#6-common-pitfalls--faq)

---

## 1. Design Philosophy & Graph Architecture

### 1.1 Why a Pure Single-Goroutine Lock-Free Model

In UI renderers, WebAssembly frontends, 60/120 FPS game loops, TUI event loops (such as BubbleTea), and actor-style state machines, 99% of state derivations and view side-effects execute synchronously on a **single main event-loop goroutine**. Embedding `sync.RWMutex` locks and per-call goroutine ID lookups inside every reactive node has severe drawbacks:

- It doubles `Signal` struct size, overflowing a single 64-byte CPU L1 cache line;
- It adds atomic synchronization overhead to every clean `Computed.Get()` read;
- Mutating a reactive DAG concurrently from arbitrary goroutines introduces domain-level data races and mid-frame tearing/glitches.

`signals` enforces a clean separation of concerns:
- **100% Lock-Free Reactive Graph**: All node reads, writes, dependency tracking, version checks, and `Effect` flushes run on the owning goroutine without mutexes or atomic writes.
- **Explicit Concurrent I/O Boundary**: The **only `sync.Mutex` in the entire package** guards the double-buffered async delivery inbox (`ScheduleAsync` / `Resource` completions), short-circuited by an `atomic.Bool` (`hasInbox`) so `Flush()` never even touches the lock when no background deliveries are pending.

### 1.2 Glitch-Free Two-Phase Push-Pull Algorithm

`signals` eliminates diamond-dependency glitches and redundant recomputations via a **Push (eager dirty notification) + Pull (lazy version-polled evaluation)** algorithm:

```mermaid
flowchart LR
    A["Signal: count"] --> B["Computed: isEven (count % 2 == 0)"]
    A --> C["Computed: clamped"]
    B --> D["Computed / Effect: summary"]
    C --> D
```

1. **Phase 1: Push (Synchronous Dirty Notification)**
   When `count.Set(newVal)` writes a distinct value:
   - `count.version++` and the global `graphEpoch++` advance.
   - Live reverse subscriber links (`consumersHead`) are traversed to set `flagDirty` downstream and enqueue dirty `Watch` / `Effect` nodes.
   - **No user computations run during Push**: reading any signal while `inNotificationPhase` is active immediately panics, preventing re-entrant notification hazards.
2. **Phase 2: Pull (Lazy Versioned Polling)**
   When user code calls `summary.Get()`, or `Flush()` runs a queued `Effect`:
   - **Global Epoch Fast-Path**: If an unobserved (`Non-Live`) `Computed` is clean and `lastCleanEpoch == graphEpoch` (no signal anywhere in the graph has changed since it was last verified clean), `Get()` returns its cached value in ~3.6 ns without polling upstream dependencies.
   - **Recursive Version Polling**: If a consumer is dirty, it polls its upstream producers in dependency order. If `count` changes from `2` to `4`, `isEven` recomputes `true == true` and does **not** increment `isEven.version`; any downstream consumer depending solely on `isEven` sees `seenVersion == isEven.version`, clears `flagDirty`, and skips execution completely.

### 1.3 Live vs. Non-Live Node Lifecycle & Automatic GC

Memory management in `signals` follows one simple rule: **reverse subscriber pointers (`dep -> sub`) exist ONLY while a node is observed by a live watcher (`Effect` / `Watch` / `Resource`)**.

| Type | Graph Role | Requires `Destroy()`? | Garbage Collection Behavior |
| --- | --- | --- | --- |
| `Signal[T]` | Producer | No | Collected automatically when unreferenced and unobserved by live watchers |
| `Computed[T]` | Consumer + Producer | **No** (has no `Destroy`) | **Non-Live** unless observed by an `Effect`/`Watch`; upstream `Signal`s hold **zero pointers** to unobserved `Computed` nodes, so they are GC'd automatically |
| `LinkedSignal[T]` | Consumer + Writable Producer | **No** | Same as `Computed`: zero reverse links while unobserved, collected automatically by Go GC |
| `EffectRef` / `Watch` | Always-**Live** Consumer | **Yes** (`ref.Destroy()` or `DestroyRef`) | Attached to upstream `consumersHead` while active; `Destroy()` detaches all links immediately for GC |
| `Resource[T]` | Owns an internal Live `Effect` & background `context.Context` | **Yes** (`res.Destroy()` or `DestroyRef`) | `Destroy()` cancels any in-flight background `ctx`, releases the `loader` closure, and detaches its internal `Effect` |

---

## 2. Core Reactive Primitives Reference

### 2.1 `Signal` & `ReadonlySignal`: Writable State

```go
// Basic writable Signal for any type T
count := signals.NewSignal(0)

// Signal with custom equality predicate and debug label
user := signals.NewSignal(User{ID: 1, Name: "Ada"}, signals.SignalOptions[User]{
    DebugName: "currentUser",
    Equal: func(a, b User) bool {
        return a.ID == b.ID && a.Name == b.Name
    },
})

// Read value (records a dependency if inside an active Computed, LinkedSignal, or Effect)
v := count.Get()

// Write new value (no-op if equal to current value: does not bump version or notify consumers)
count.Set(10)

// Functional update (updater cannot be nil; reading prev is untracked to prevent self-loops, while external signal reads inside updater are tracked)
count.Update(func(prev int) int {
    return prev + 1
})

// Zero-allocation read-only projection (returned by value: 16B interface view, 0 heap allocs)
ro := count.AsReadonly()
_ = ro.Get()
```

### 2.2 Three-Tier Equality Strategy (`EqualFn`)

Whenever `Signal.Set`, `Computed`, `LinkedSignal`, or `Resource.Set` evaluates whether a value changed, `signals` applies three tiers in order:

1. **Custom `EqualFn[T]` (Highest Priority)**: If `Options.Equal != nil`, executes `Equal(oldVal, newVal)` inside an untracked context.
2. **Strictly Comparable Zero-Alloc Fast-Path (Default)**: At node construction, `reflect.TypeFor[T]()` checks once whether `T` is strictly comparable (`bool`, numeric types, `string`, pointers, channels, or `struct`s / `array`s whose fields are all strictly comparable). If so, `flagComparable` is set and runtime comparisons execute `any(a) == any(b)` on the stack (**0 reflection, 0 heap allocations**), while treating IEEE-754 `float32`/`float64` `NaN == NaN` as equal (including defined float types, aligned with Angular's `Object.is`). Structs/arrays containing `interface{}` fields are excluded from this flag so uncomparable dynamic interface payloads can never cause a runtime `==` panic.
3. **Dynamic / Uncomparable Safe Fallback**: For `slice`, `map`, `func`, or interface-bearing types without a custom `Equal`, `signals` safely falls back to runtime type checking + `reflect.DeepEqual(a, b)`.

> **Performance Tip**: For high-frequency signals holding slices (`[]T`) or maps, pass an explicit `Equal` function (such as `slices.Equal`, or `func(_, _ []T) bool { return false }` to always notify on `Set`) to avoid `reflect.DeepEqual` reflection and interface boxing.

### 2.3 `Computed`: Lazy Pure Derived Signals

`Computed[T]` is a **strictly read-only, lazily evaluated, memoized** derivation:

```go
price := signals.NewSignal(100)
qty := signals.NewSignal(2)

total := signals.NewComputed(func() int {
    return price.Get() * qty.Get()
}, signals.SignalOptions[int]{
    DebugName: "cartTotal",
})

// Computation does NOT execute until the first Get() call!
fmt.Println(total.Get()) // 200
fmt.Println(total.Get()) // 200 (cached fast-path, ~3.6 ns)
```

**Key Guarantees:**
- **Dynamic Dependency Pruning**: If run 1 evaluates `if flag.Get() { return a.Get() } else { return b.Get() }` (tracking `[flag, a]`) and `flag` flips to `false`, run 2 tracks `[flag, b]` and automatically unlinks and recycles the trailing `a` dependency link into the node's inline free list. Subsequent writes to `a` will not dirty this `Computed`.
- **Panic Memoization & Version Advancement**: If `computation` panics (excluding `*CrossGoroutineError`), the panic payload is cached and `version` increments; repeated `Get()` calls re-panic the cached value until an upstream dependency changes, at which point `Get()` re-evaluates and can either recover cleanly or propagate a new error to recovering consumers.
- **Strict Write Prohibition**: Mutating any `Signal` / `LinkedSignal` or creating a `Resource` anywhere inside a `Computed` (or `LinkedSignal` derivation) call stack panics with `"signals: cannot write to signals within a computed derivation"` — **even if wrapped inside `Untrack` or `UntrackDo`**.
- **Cycle Detection**: Self-referential or cyclic chains (`A -> B -> A`) immediately panic with `"signals: Detected cycle in computations."`.

### 2.4 `LinkedSignal`: Writable Derived Signals

`LinkedSignal[T]` models state that **derives its default value from upstream signals (and resets whenever they change) while permitting manual `Set` / `Update` overrides in between** (e.g., an active item selection that resets when the list of items changes).

#### Mode A: Shorthand `NewLinkedSignal`
```go
items := signals.NewSignal([]string{"A", "B", "C"})

activeItem := signals.NewLinkedSignal(func() string {
    list := items.Get()
    if len(list) == 0 {
        return ""
    }
    return list[0]
})

fmt.Println(activeItem.Get()) // "A"
activeItem.Set("C")           // Manual override
fmt.Println(activeItem.Get()) // "C"

items.Set([]string{"X", "Y"}) // Upstream items changed -> resets automatically!
fmt.Println(activeItem.Get()) // "X"
```

#### Mode B: History-Aware `NewLinkedSignalWithPrev`
Use `NewLinkedSignalWithPrev` when reset logic needs to inspect the **previous source value and previous derived/overridden value**:

```go
pageOptions := signals.NewSignal([]int{10, 20, 50})

pageSize := signals.NewLinkedSignalWithPrev(
    pageOptions.Get, // source function
    func(opts []int, prev *signals.LinkedPrevious[[]int, int]) int {
        // prev is nil on initial evaluation, after an unoverridden error, or if source has never succeeded before.
        if prev != nil && slices.Contains(opts, prev.Value) {
            return prev.Value // Preserve user's selection if still present in new options
        }
        return opts[0]
    },
)
```

> **Memory Borrowing Contract**: To keep upstream resets **`0 allocs/op`**, the `prev *LinkedPrevious[S, D]` pointer references an inline slot on the node that is zeroed as soon as `computation` returns (preventing stale references from pinning memory against GC). **Do not retain the `prev` pointer across calls**; copy `*prev` if you need to store a snapshot.

#### Mode C: `LinkedSignalOptions.Set` Write Interceptor (Two-Way Sync / Clamping)
Configuring `Set: func(newVal D, rawSet func(D))` intercepts `Set` and `Update` calls, allowing you either to apply a clamped local override via `rawSet(...)` or route writes back to upstream signals:

```go
celsius := signals.NewSignal(0.0)
fahrenheit := signals.NewLinkedSignal(
    func() float64 { return celsius.Get()*1.8 + 32 },
    signals.LinkedSignalOptions[float64]{
        Set: func(newF float64, rawSet func(float64)) {
            if newF < -459.67 {
                rawSet(-459.67) // Clamp locally at absolute zero
                return
            }
            celsius.Set((newF - 32) / 1.8) // Propagate write upstream
        },
    },
)
```

### 2.5 `Effect`, `DestroyRef`, & Low-Level `CreateWatch`

#### `Effect` & `OnCleanup`
`Effect` runs **synchronously once inside an implicit `Batch`** upon creation to establish its initial dependencies, and re-executes whenever tracked dependencies change:

```go
destroyRef := signals.NewDestroyRef()
defer destroyRef.Destroy() // Destroys all bound Effects and Resources in LIFO order

query := signals.NewSignal("golang")

ref := signals.Effect(func() {
    q := query.Get()
    timer := time.NewTimer(300 * time.Millisecond)

    // Runs untracked before the next execution of this Effect, or when Destroy() is called
    signals.OnCleanup(func() {
        timer.Stop()
    })
}, signals.EffectOptions{
    DestroyRef: destroyRef,
    DebugName:  "searchDebounceEffect",
})
_ = ref // Can also be torn down individually at any time via ref.Destroy()
```

**Reliability Guarantees:**
- Signal writes **are allowed** inside `Effect` (`flagAllowWrites`). Wrapping the initial synchronous run in `Batch` ensures self-writes settle cleanly in FIFO waves after dependency tracking completes.
- `signals.OnCleanup(fn)` binds to the currently executing `Effect` / `Watch` (including inside composable helper functions and `UntrackDo` blocks, while panicking if called outside synchronous execution, during the notification phase, inside a `Computed`/`LinkedSignal` derivation, or inside a cleanup callback itself). Registering a single cleanup allocates **0 extra heap objects**; calling `OnCleanup` multiple times within the same run chains all registered cleanups in order (with `defer` protection so later cleanups still run even if an earlier one panics).
- If an `Effect` panics during its initial constructor run, it automatically detaches from all signals read prior to the panic so no unreachable zombie subscriber leaks.
- `DestroyRef.Destroy()` isolates panics across callbacks: even if one teardown panics, all remaining `Effect` disconnections and `Resource` context cancellations still execute before the first panic is re-thrown.

#### Low-Level Framework Primitive: `CreateWatch`
When building custom component renderers with per-component dirty queues instead of the global `Effect` queue, use `CreateWatch`:

```go
w := signals.CreateWatch(
    func() {
        renderComponentView()
    },
    func(dirtyWatch *signals.Watch) {
        // Invoked during the Push notification phase!
        // Never read signals or call dirtyWatch.Run() synchronously here — enqueue dirtyWatch (or call dirtyWatch.Destroy() if unmounted).
        renderQueue = append(renderQueue, dirtyWatch)
    },
    false, // allowSignalWrites: typically false for pure view renderers
)
defer w.Destroy()

w.Run() // CreateWatch does NOT run automatically; call w.Run() or w.Notify() to start tracking
```

### 2.6 `Untrack` & `UntrackDo`: Non-Reactive Reads

Use `Untrack` (returning a value) or `UntrackDo` (void block) to read signals inside a `Computed` or `Effect` without subscribing to them:

```go
// 1. Value-returning: pass a .Get method value directly
msg := signals.NewComputed(func() string {
    // Recomputes only when activeTab changes; changes to loggerLevel are ignored
    return fmt.Sprintf("[%s] tab=%s", signals.Untrack(loggerLevel.Get), activeTab.Get())
})

// 2. Void callback block (commonly used in Effect to read-modify-write another Signal without self-tracking)
signals.Effect(func() {
    ev := incomingEvent.Get()
    signals.UntrackDo(func() {
        eventCount.Set(eventCount.Get() + 1) // Does not subscribe the outer Effect to eventCount
    })
    _ = ev
})
```

> **Architecture Note — `Untrack` vs. Internal Hook Isolation (`pauseReactiveContext`)**:
> - `Untrack` / `UntrackDo` **only disables signal dependency tracking** (`activeConsumer = nil`) while **keeping the current `Effect` / `Watch` scope (`executingWatch`) active**, so calling `signals.OnCleanup(fn)` inside an `UntrackDo` block within an `Effect` still works as expected.
> - In Angular, `effect((onCleanup) => ...)` passes `onCleanup` as a local parameter, so external hooks like `equal` cannot access it lexically and `untracked(...)` alone is sufficient. Because `signals` exposes a package-level `signals.OnCleanup(fn)`, node-level and runtime callbacks (`EqualFn`, `LinkedSignalOptions.Set`, `DestroyRef` teardowns, cleanup execution, `SetScheduler`, and `ScheduleAsync` inbox draining) use internal `pauseReactiveContext()` to clear **both** `activeConsumer` and `executingWatch` — ensuring accidental `OnCleanup` calls inside comparators or hooks panic immediately instead of silently attaching to a caller `Effect`.

### 2.7 `Batch`, `Flush`, & `SetScheduler`: Coalescing & Frame Loops

#### Default Mode (Synchronous Auto-Flush)
When no custom scheduler is installed (`SetScheduler(nil)`, the default) and outside `Batch`, every state-changing `Signal.Set` automatically runs `Flush()` before returning, making side-effects immediately observable.

Use `Batch` (nestable to arbitrary depth) to coalesce multiple writes into a single flush at the exit of the outermost `Batch`:

```go
signals.Batch(func() {
    x.Set(10)
    y.Set(20)
    z.Set(30)
}) // Dirty Effects and any async inbox items flush once here!
```

#### Frame / Event-Loop Driven Mode (`SetScheduler` + `Flush`)
In GUI toolkits, TUIs, WebAssembly apps, or game engines, install a scheduler hook to coalesce all same-frame signal writes and background completions into one `Flush()` call per frame/tick:

```go
// onSchedule fires at most ONCE per pending cycle (atomic CAS coalescing) until Flush() runs.
// If pending inbox or effect work already exists when SetScheduler is called, onSchedule fires immediately.
wakeCh := make(chan struct{}, 1)
prev := signals.SetScheduler(func(flush func()) {
    select {
    case wakeCh <- struct{}{}:
    default:
    }
})
defer signals.SetScheduler(prev)

// Inside your owning goroutine's event loop:
for {
    select {
    case <-wakeCh:
        signals.Flush() // Drains ScheduleAsync/Resource inbox first, then flushes dirty Effects in FIFO waves
    case <-quitCh:
        return
    }
}
```

> **Panic-Safe Queue Preservation & Auto-Rewake**: If the first `Effect` or `ScheduleAsync` callback inside `Flush()` panics and your event loop `recover()`s it, remaining unexecuted `Effect`s and inbox deliveries in that batch are **never lost or zombied** — they are restored to the head of the queue in exact FIFO order, and `customScheduler` is automatically re-notified for the next tick. Runaway self-triggering cycles exceeding `100,000` flush iterations panic with `"signals: possible infinite effect update loop detected"`.

---

## 3. Concurrency Model & Cross-Goroutine Patterns

### 3.1 Single-Goroutine Ownership Contract & Thread-Safety Matrix

The entire reactive graph belongs to **one owning goroutine**. Follow this boundary strictly:

| Operation / API | Owning Goroutine | Background Goroutines (incl. `Resource` `loader`) |
| --- | :---: | :---: |
| `NewSignal` / `Get` / `Set` / `Update` / `AsReadonly` | ✅ Safe | ❌ **Forbidden** (unsynchronized data race) |
| `NewComputed` / `Get` | ✅ Safe | ❌ **Forbidden** (`Get` mutates links and memoized state) |
| `NewLinkedSignal*` / `Get` / `Set` / `Update` | ✅ Safe | ❌ **Forbidden** |
| `Effect` / `CreateWatch` / `DestroyRef` / `Batch` | ✅ Safe | ❌ **Forbidden** |
| `Flush()` / `SetScheduler(...)` | ✅ Safe | ❌ **Forbidden** (`Flush` must run on the owning goroutine) |
| **`ScheduleAsync(fn func())`** | ✅ Safe | ✅ **Thread-safe from ANY goroutine!** |
| `NewResource` `params` callback | ✅ Runs synchronously on owning goroutine | — |
| `NewResource` `loader(ctx, req)` callback | — | ✅ Runs concurrently in a background goroutine (never read/write signals inside!) |

### 3.2 Reading Reactive State for Background Work

Background goroutines must **never** hold `*Signal[T]` and call `s.Get()` directly (even read-only access races with multi-word value writes and graph mutations). Always **read plain Go value snapshots on the owning goroutine** and pass plain values into worker goroutines:

```go
// ✅ Correct: capture plain Go value snapshots on the owning goroutine first
endpoint := apiEndpointSig.Get()
timeout := timeoutSig.Get()

go func(url string, d time.Duration) {
    res, err := doHTTPRequest(url, d)
    signals.ScheduleAsync(func() {
        // Safely mutates signals on the owning goroutine during Flush()
        if err != nil {
            errSig.Set(err)
            return
        }
        dataSig.Set(res)
    })
}(endpoint, timeout)
```

### 3.3 Pattern 1: `ScheduleAsync` + `SetScheduler` + `Flush` Event Loop

`ScheduleAsync(fn)` bridges arbitrary background goroutines (network readers, timers, file watchers, WebSocket loops) back to the owning goroutine:

1. A worker goroutine calls `signals.ScheduleAsync(func() { ... })`, appending the callback to `inboxActive` and setting `hasInbox = true`.
2. If `SetScheduler` is configured, `ScheduleAsync` wakes your event loop (coalescing concurrent bursts into a single wake signal).
3. Your owning goroutine runs `signals.Flush()`, swapping out the inbox buffer in O(1), executing all callbacks on the owning goroutine, and flushing all resulting dirty `Effect`s in the same tick.

### 3.4 Pattern 2: `Resource` Declarative Concurrent Loaders

For reactive async data fetching ("track reactive params -> cancel stale in-flight request -> run background goroutine loader -> deliver result to reactive state"), use `NewResource` or `NewResourceWithOpt`.

#### Lifecycle State Machine (`ResourceStatus`)

```mermaid
stateDiagram-v2
    [*] --> Idle: params returns (zero, false)
    [*] --> Loading: params returns active request
    Idle --> Loading: params becomes active
    Loading --> Resolved: loader returns (val, nil)
    Loading --> Error: loader returns error / panics or params panics
    Loading --> Idle: params returns (_, false) or Destroy() (cancels ctx)
    Resolved --> Reloading: res.Reload() (retains previous Value)
    Error --> Reloading: res.Reload() after loader error
    Reloading --> Resolved: loader succeeds
    Reloading --> Error: loader fails
    Resolved --> Local: res.Set(v) / res.Update(fn)
    Local --> Loading: upstream params changes
```

#### Usage with Idle Opt-Out (`NewResourceWithOpt`)

```go
destroyRef := signals.NewDestroyRef()
defer destroyRef.Destroy()

keyword := signals.NewSignal("")

searchRes := signals.NewResourceWithOpt(
    func() (string, bool) {
        q := strings.TrimSpace(keyword.Get())
        if q == "" {
            return "", false // Opt out -> stays in ResourceIdle (and cancels any active load!)
        }
        return q, true
    },
    func(ctx context.Context, req signals.ResourceRequest[string]) ([]string, error) {
        // Runs concurrently in a background goroutine!
        // 1. ctx is cancelled automatically when keyword changes, Set() is called, or on Destroy().
        // 2. req.Params is a plain snapshot; req.PreviousStatus reports the prior ResourceStatus.
        return queryBackend(ctx, req.Params)
    },
    signals.ResourceOptions[[]string]{
        DefaultValue: []string{},
        DestroyRef:   destroyRef,
        DebugName:    "searchResource",
    },
)
```

#### Two Ways to Read `Resource` on the Owning Goroutine

1. **Idiomatic Go Style: `Get() (T, error)` (Never panics on domain errors — Recommended)**:
   ```go
   items, err := searchRes.Get() // Tracks reactive dependency; returns (DefaultValue, err) in ResourceError
   ```
2. **Angular-Aligned Style: `HasValue()` / `Error()` / `Value()`**:
   - `searchRes.Status()`: `ResourceStatus` (`Idle`, `Loading`, `Reloading`, `Resolved`, `Error`, `Local`)
   - `searchRes.IsLoading()`: `true` when `Loading` or `Reloading`
   - `searchRes.HasValue()`: `true` when holding a valid `Resolved` or `Local` value (`false` in `ResourceError`)
   - `searchRes.Value()`: returns current value (or `DefaultValue` while loading/idle); **panics with `*signals.ResourceValueError` (unwrappable via `errors.Is` / `errors.As`) if read while in `ResourceError`**.
   - *Lazy Projection Footprint*: All five derived `Computed` projections (`Value`, `Status`, `IsLoading`, `Error`, `HasValue`) are initialized lazily on first access, avoiding unused allocations when only `Get()` is used.

#### Manual `Reload()` & Optimistic Local Overrides (`Set` / `Update`)
- `ok := searchRes.Reload()`: Re-triggers the background `loader` for the current params in `ResourceReloading` status while **retaining the previous resolved value (`HasValue() == true`)**. If the reloaded value equals the retained value (per `ResourceOptions.Equal`), `Value()`-only `Effect`s do not even re-fire! Returns `false` when `Idle`, `Loading`, `Reloading`, or when `params()` itself panicked without producing valid parameters.
- `searchRes.Set(localItems)` / `searchRes.Update(fn)`: Cancels any in-flight load immediately and switches status to `ResourceLocal` until upstream `params` next changes.

---

## 4. Debug Single-Goroutine Ownership Guard (`-race` / `-tags=sigdebug`)

To catch accidental cross-goroutine reactive calls early during development and CI, `signals` ships with a build-tag-gated ownership guard:

- **Production Builds (default)**: `BindGoroutine()` and all internal guard checks compile down to empty functions that inline away completely (**`0 ns`, `0 B` overhead**).
- **Debug / Race Builds (`-race` or `-tags=sigdebug`)**: Activates runtime goroutine ownership checks automatically!

### Best Practice: Call `signals.BindGoroutine()` at Loop Startup

```go
func main() {
    // Pin the current goroutine as the sole legal owner of the reactive graph
    signals.BindGoroutine()
    defer signals.UnbindGoroutine()

    runMainEventLoop()
}
```

Any violation immediately panics with a structured `*signals.CrossGoroutineError` (inspectable via `errors.As`):
1. **Direct reactive calls from any non-owning goroutine** (caught 100% of the time once `BindGoroutine()` is called, even when the owning goroutine is idle):
   `signals: illegal cross-goroutine reactive access Signal.Set ("counter") from goroutine 34 (owned by goroutine 1); use Resource or ScheduleAsync`
2. **Direct reactive reads/writes inside a `Resource` background `loader`** (caught 100% of the time under `-race` / `-tags=sigdebug` even without `BindGoroutine()`):
   `signals: illegal reactive access Signal.Get ("token") inside Resource background loader (goroutine 21); read reactive dependencies in Resource params and deliver updates via return value or ScheduleAsync`

---

## 5. Memory Layout, Zero-Allocation Mechanics, & Benchmarks

### 64-Bit Struct Footprint Budget

| Struct | Exact Size (64-bit) | Creation Heap Allocs | Architectural Notes |
| --- | :---: | :---: | --- |
| `producerNode` | **48 B** | — | Compact `uint16` flags + `uint8` state + `uint8` inline link counter |
| `dependencyLink` | **48 B** | 0 (inline for ≤2 deps) | Intrusive node shared by forward dependency list and reverse live-subscriber list |
| `Signal[int]` | **64 B** | **1 alloc** | Fits inside **a single 64-byte CPU cache line** |
| `consumerNode` | **192 B** | — | `producerNode` embedded at byte offset 0 + 2-slot `inlineLinks` pool + `freeLinks` freelist |
| `Computed[int]` | **232 B** | **1 alloc** | Lazy evaluation; zero reverse pointers while non-live |
| `EffectRef` | **216 B** | **1 alloc** | Inlines `Watch` directly with no extra wrapper object |
| `DestroyRef` | **32 B** | **1 alloc** | Lightweight LIFO teardown slice |
| `ReadonlySignal[T]` / `ReadonlyResource[T]` | **16 B (value)** | **0 allocs** | `AsReadonly()` returns a stack-allocated interface view |

### Benchmarks (Apple M2, `darwin/arm64`, Go 1.27)

| Benchmark | Time / Op | Bytes / Op | Allocs / Op |
| --- | :---: | :---: | :---: |
| `BenchmarkCleanComputedGet` (clean cached derived read) | **3.65 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkSignalSetAndComputedGet` (write + dirty recompute) | **30.72 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkZeroAllocVec3Pipeline` (`Vec3` struct `Signal -> Computed -> Effect` pipeline) | **77.60 ns/op** | **0 B/op** | **0 allocs/op** |

### Tips for `0 allocs/op` Reactive Hot Paths

1. **Prefer value-type structs (`Vec3`, `Rect`, fixed arrays)**: Consumers with ≤2 upstream dependencies use `consumerNode`'s embedded `inlineLinks [2]dependencyLink` with zero heap link allocations; higher-arity consumers recycle detached links via per-node `freeLinks`.
2. **Double-buffered queue reuse**: Both `Flush()` (`effectActive` / `effectSpare`) and `ScheduleAsync` (`inboxActive` / `inboxSpare`) swap backing slices in O(1) and `clear()` references before recycling, sustaining `0 allocs/op` after initial warm-up.
3. **Provide typed `EqualFn[T]` for non-comparable types**: Supplying `Equal: func(a, b MySliceState) bool { ... }` avoids interface boxing in `defaultFallbackEqual`.

---

## 6. Common Pitfalls & FAQ

### Q1: Why didn't mutating a slice element or pointer field in-place trigger my `Effect`?
```go
list := signals.NewSignal([]int{1, 2, 3})
s := list.Get()
s[0] = 99
list.Set(s) // ⚠️ s aliases the exact same backing array already stored inside list! Both old and new read [99, 2, 3], so DeepEqual sees no change!
```
**Solution**: Use immutable copy-on-write updates (or pass `Equal: func(_, _ []int) bool { return false }`):
```go
list.Update(func(prev []int) []int {
    next := slices.Clone(prev)
    next[0] = 99
    return next
})
```

### Q2: Why did `s.Set(s.Get() + 1)` inside an `Effect` panic with an infinite update loop?
Calling `s.Get()` directly inside `Effect` subscribes that `Effect` to `s`, and `s.Set(...)` immediately marks the same `Effect` dirty again.
**Solution**: Use `s.Update(func(v int) int { return v + 1 })` (whose read is untracked) or `signals.Untrack(s.Get)`.

### Q3: When do `ScheduleAsync(fn)` callbacks run if `SetScheduler` was not configured?
Without `SetScheduler`, `ScheduleAsync` safely enqueues `fn` into the inbox without running `Flush()` on the background goroutine (which would violate single-goroutine ownership). The inbox drains on the owning goroutine's next explicit `signals.Flush()` call (or next synchronous `Signal.Set` / `Batch` completion). Any application using `Resource` or `ScheduleAsync` should install `SetScheduler` and drive `signals.Flush()` from its main loop.

### Q4: How do I integrate `signals` with the browser event loop under WebAssembly (`GOOS=js GOARCH=wasm`)?
Hook `SetScheduler` into `queueMicrotask` or `requestAnimationFrame`:
```go
flushJS := js.FuncOf(func(_ js.Value, _ []js.Value) any {
    signals.Flush()
    return nil
})
signals.SetScheduler(func(_ func()) {
    js.Global().Call("queueMicrotask", flushJS)
})
```
All signal mutations within the same DOM event or async callback will automatically coalesce into a single microtask DOM update.
