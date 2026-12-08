# `github.com/gradii/signals` Developer Guide & Architecture Manual

**English** | [简体中文](./guide.zh-CN.md) | [Design Boundaries Charter](./design-boundaries.md) | [Back to README](../README.md)

`signals` is a **zero-dependency, per-`Runtime` lock-free single-goroutine, zero-steady-state-allocation (`0 allocs/op`)** fine-grained reactive state library for Go 1.27+, with **zero mutable package-level global variables**. Its two-phase push-pull graph algorithm and core primitives map directly to Angular Signals (`Signal`, `Computed`, `LinkedSignal`, `Watch`/`Effect`, `OnCleanup`, `DestroyRef`, `Untrack`, `Batch`/`Flush`/`SetScheduler`), encapsulated inside an explicit `*signals.Runtime` and augmented with `Resource` and `ScheduleAsync` to bridge Go's concurrent background goroutines safely.

---

## Table of Contents

1. [Design Philosophy & Graph Architecture](#1-design-philosophy--graph-architecture)
   - [Why an Explicit Per-`Runtime` Single-Goroutine Lock-Free Model](#11-why-an-explicit-per-runtime-single-goroutine-lock-free-model)
   - [Glitch-Free Two-Phase Push-Pull Algorithm](#12-glitch-free-two-phase-push-pull-algorithm)
   - [Live vs. Non-Live Node Lifecycle & Automatic GC](#13-live-vs-non-live-node-lifecycle--automatic-gc)
2. [Core Reactive Primitives Reference](#2-core-reactive-primitives-reference)
   - [`Runtime`, `Signal`, & `ReadonlySignal`: Isolated Graph & Writable State](#21-runtime-signal--readonlysignal-isolated-graph--writable-state)
   - [Three-Tier Equality Strategy (`EqualFn`)](#22-three-tier-equality-strategy-equalfn)
   - [`Computed`: Lazy Pure Derived Signals](#23-computed-lazy-pure-derived-signals)
   - [`LinkedSignal`: Writable Derived Signals](#24-linkedsignal-writable-derived-signals)
   - [`Effect`, `OnCleanup`, `DestroyRef`, & Low-Level `CreateWatch`](#25-effect-oncleanup-destroyref--low-level-createwatch)
   - [`Untrack` & `UntrackDo`: Non-Reactive Reads](#26-untrack--untrackdo-non-reactive-reads)
   - [`Batch`, `Flush`, & `SetScheduler`: Five Standard Flushing Patterns](#27-batch-flush--setscheduler-five-standard-flushing-patterns)
3. [Concurrency Model & Cross-Goroutine Patterns](#3-concurrency-model--cross-goroutine-patterns)
   - [Per-`Runtime` Single-Goroutine Ownership Contract & Thread-Safety Matrix](#31-per-runtime-single-goroutine-ownership-contract--thread-safety-matrix)
   - [Reading Reactive State for Background Work](#32-reading-reactive-state-for-background-work)
   - [Pattern 1: `rt.ScheduleAsync` + `rt.SetScheduler` + `rt.Flush` Event Loop](#33-pattern-1-rtscheduleasync--rtsetscheduler--rtflush-event-loop)
   - [Pattern 2: `Resource` Declarative Concurrent Loaders](#34-pattern-2-resource-declarative-concurrent-loaders)
4. [Debug Single-Goroutine Ownership Guard (`-race` / `-tags=sigdebug`)](#4-debug-single-goroutine-ownership-guard--race---tagssigdebug)
5. [Memory Layout, Zero-Allocation Mechanics, & Benchmarks](#5-memory-layout-zero-allocation-mechanics--benchmarks)
6. [Common Pitfalls & FAQ](#6-common-pitfalls--faq)

---

## 1. Design Philosophy & Graph Architecture

### 1.1 Why an Explicit Per-`Runtime` Single-Goroutine Lock-Free Model

In UI renderers, WebAssembly frontends, 60/120 FPS game loops, TUI event loops (such as BubbleTea), SSR workers, and actor-style state machines, 99% of state derivations and view side-effects for a given session execute synchronously on **one event-loop goroutine**.

At the same time, Go programs routinely host **multiple independent reactive sessions in parallel** inside a single process (for example: `t.Parallel()` unit tests, multi-client SSH/TUI servers, per-request SSR pipelines, or independent actors). Storing tracking stacks or dirty queues in package-level globals forces either global mutexes or race conditions across sessions, whereas embedding `sync.RWMutex` locks inside every `Signal` node bloats memory and slows down every read.

`signals` solves both problems cleanly by making `*signals.Runtime` mandatory (`rt := signals.NewRuntime()`):

- **Zero Mutable Package-Level Globals**: Every tracking cursor (`activeConsumer`, `executingWatch`), epoch counter (`graphEpoch`), dirty `Effect` queue, scheduler hook, debug goroutine guard, and async delivery inbox lives inside `*signals.Runtime`. Separate `Runtime` instances share **zero** mutable state and run concurrently across separate goroutines with zero lock contention.
- **100% Lock-Free Intra-`Runtime` Graph**: Within a single `Runtime`, all node reads, writes, dependency tracking, version checks, and `rt.Flush()` waves execute on that `Runtime`'s owning goroutine without mutexes or atomic writes.
- **Explicit Concurrent I/O Boundary**: The **only `sync.Mutex` in a `Runtime`** guards its double-buffered async delivery inbox (`rt.ScheduleAsync` / `rt.NewResource` completions), short-circuited by an `atomic.Bool` (`hasInbox`) so `rt.Flush()` never even touches the lock when no background deliveries are pending.

### 1.2 Glitch-Free Two-Phase Push-Pull Algorithm

Within each `Runtime`, `signals` eliminates diamond-dependency glitches and redundant recomputations via a **Push (eager dirty notification) + Pull (lazy version-polled evaluation)** algorithm:

```mermaid
flowchart LR
    A["Signal: count"] --> B["Computed: isEven (count % 2 == 0)"]
    A --> C["Computed: clamped"]
    B --> D["Computed / Effect: summary"]
    C --> D
```

1. **Phase 1: Push (Synchronous Dirty Notification)**
   When `count.Set(newVal)` writes a distinct value:
   - `count.version++` and the owning `Runtime`'s `rt.graphEpoch++` advance.
   - Live reverse subscriber links (`consumersHead`) are traversed to set `flagDirty` downstream and enqueue dirty `Watch` / `Effect` nodes on `rt`.
   - **No user computations run during Push**: reading or writing any signal on `rt` while `rt.inNotificationPhase` is active immediately panics, preventing re-entrant notification hazards.
2. **Phase 2: Pull (Lazy Versioned Polling)**
   When user code calls `summary.Get()`, or `rt.Flush()` runs a queued `Effect`:
   - **Runtime Epoch Fast-Path**: If an unobserved (`Non-Live`) `Computed` is clean and `lastCleanEpoch == rt.graphEpoch` (no signal anywhere in `rt` has changed since it was last verified clean), `Get()` returns its cached value in ~3.6 ns without polling upstream dependencies.
   - **Recursive Version Polling**: If a consumer is dirty, it polls its upstream producers in dependency order. If `count` changes from `2` to `4`, `isEven` recomputes `true == true` and does **not** increment `isEven.version`; any downstream consumer depending solely on `isEven` sees `seenVersion == isEven.version`, clears `flagDirty`, and skips execution completely.

### 1.3 Live vs. Non-Live Node Lifecycle & Automatic GC

Memory management in `signals` follows one simple rule: **reverse subscriber pointers (`dep -> sub`) exist ONLY while a node is observed by a live watcher (`Effect` / `Watch` / `Resource`)**.

| Type | Graph Role | Requires `Destroy()`? | Garbage Collection Behavior |
| --- | --- | --- | --- |
| `Runtime` | Isolated Graph & Scheduler | No (stop loop / destroy active `Resource`s) | Collected automatically once unreferenced and in-flight background `Resource` goroutines exit |
| `Signal[T]` | Producer | No | Collected automatically when unreferenced and unobserved by live watchers |
| `Computed[T]` | Consumer + Producer | **No** (has no `Destroy`) | **Non-Live** unless observed by an `Effect`/`Watch`; upstream `Signal`s hold **zero pointers** to unobserved `Computed` nodes, so they are GC'd automatically |
| `LinkedSignal[T]` | Consumer + Writable Producer | **No** | Same as `Computed`: zero reverse links while unobserved, collected automatically by Go GC |
| `EffectRef` / `Watch` | Always-**Live** Consumer | **Yes** (`ref.Destroy()` or `DestroyRef`) | Attached to upstream `consumersHead` while active; `Destroy()` detaches all links immediately for GC |
| `Resource[T]` | Owns an internal Live `Effect` & background `context.Context` | **Yes** (`res.Destroy()` or `DestroyRef`) | `Destroy()` cancels any in-flight background `ctx`, releases the `loader` closure, and detaches its internal `Effect` |

---

## 2. Core Reactive Primitives Reference

### 2.1 `Runtime`, `Signal`, & `ReadonlySignal`: Isolated Graph & Writable State

Every reactive primitive is constructed via a method on `*signals.Runtime` (leveraging Go 1.27 generic methods on `*Runtime`). Calling any reactive constructor or operation on a `nil` `*Runtime` panics immediately with `"signals: Runtime cannot be nil"`.

```go
// Create an isolated reactive Runtime (optionally passing RuntimeOptions{Scheduler: ...})
rt := signals.NewRuntime()

// Basic writable Signal for any type T
count := rt.NewSignal(0)

// Signal with custom equality predicate and debug label
user := rt.NewSignal(User{ID: 1, Name: "Ada"}, signals.SignalOptions[User]{
    DebugName: "currentUser",
    Equal: func(a, b User) bool {
        return a.ID == b.ID && a.Name == b.Name
    },
})

// Read value (records a dependency if inside an active Computed, LinkedSignal, or Effect on the same Runtime)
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

1. **Custom `EqualFn[T]` (Highest Priority)**: If `Options.Equal != nil`, executes `Equal(oldVal, newVal)` inside an isolated non-reactive context.
2. **Strictly Comparable Zero-Alloc Fast-Path (Default)**: At node construction, `reflect.TypeFor[T]()` checks once whether `T` is strictly comparable (`bool`, numeric types, `string`, pointers, channels, or `struct`s / `array`s whose fields are all strictly comparable). If so, `flagComparable` is set and runtime comparisons execute `any(a) == any(b)` on the stack (**0 reflection, 0 heap allocations**), while treating IEEE-754 `float32`/`float64` `NaN == NaN` as equal (including defined float types, aligned with Angular's `Object.is`). Structs/arrays containing `interface{}` fields are excluded from this flag so uncomparable dynamic interface payloads can never cause a runtime `==` panic.
3. **Dynamic / Uncomparable Safe Fallback**: For `slice`, `map`, `func`, or interface-bearing types without a custom `Equal`, `signals` safely falls back to runtime type checking + `reflect.DeepEqual(a, b)`.

> **Performance Tip**: For high-frequency signals holding slices (`[]T`) or maps, pass an explicit `Equal` function (such as `slices.Equal`, or `func(_, _ []T) bool { return false }` to always notify on `Set`) to avoid `reflect.DeepEqual` reflection and interface boxing.

### 2.3 `Computed`: Lazy Pure Derived Signals

`Computed[T]` is a **strictly read-only, lazily evaluated, memoized** derivation bound to `rt`:

```go
price := rt.NewSignal(100)
qty := rt.NewSignal(2)

total := rt.NewComputed(func() int {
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
- **Strict Write Prohibition**: Mutating any `Signal` / `LinkedSignal` or creating a `Resource` on `rt` anywhere inside a `Computed` (or `LinkedSignal` derivation) call stack panics with `"signals: cannot write to signals within a computed derivation"` — **even if wrapped inside `rt.Untrack` or `rt.UntrackDo`**.
- **Cycle Detection & Recovery**: Self-referential or cyclic chains (`A -> B -> A`) immediately panic with `"signals: Detected cycle in computations."`, preserving live DAG flags so upstream state updates can break the cycle cleanly on later epochs.

### 2.4 `LinkedSignal`: Writable Derived Signals

`LinkedSignal[T]` models state that **derives its default value from upstream signals (and resets whenever they change) while permitting manual `Set` / `Update` overrides in between** (e.g., an active item selection that resets when the list of items changes).

#### Mode A: Shorthand `rt.NewLinkedSignal`
```go
items := rt.NewSignal([]string{"A", "B", "C"})

activeItem := rt.NewLinkedSignal(func() string {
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

#### Mode B: History-Aware `rt.NewLinkedSignalWithPrev`
Use `rt.NewLinkedSignalWithPrev` when reset logic needs to inspect the **previous source value and previous derived/overridden value**:

```go
pageOptions := rt.NewSignal([]int{10, 20, 50})

pageSize := rt.NewLinkedSignalWithPrev(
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
celsius := rt.NewSignal(0.0)
fahrenheit := rt.NewLinkedSignal(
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

### 2.5 `Effect`, `OnCleanup`, `DestroyRef`, & Low-Level `CreateWatch`

#### `rt.Effect` & `rt.OnCleanup`
`rt.Effect` runs **synchronously once inside an implicit `rt.Batch`** upon creation to establish its initial dependencies, and re-executes whenever tracked dependencies on `rt` change:

```go
destroyRef := rt.NewDestroyRef()
defer destroyRef.Destroy() // Destroys all bound Effects and Resources in LIFO order

query := rt.NewSignal("golang")

ref := rt.Effect(func() {
    q := query.Get()
    timer := time.NewTimer(300 * time.Millisecond)

    // Runs untracked before the next execution of this Effect, or when Destroy() is called
    rt.OnCleanup(func() {
        timer.Stop()
    })
    _ = q
}, signals.EffectOptions{
    DestroyRef: destroyRef,
    DebugName:  "searchDebounceEffect",
})
_ = ref // Can also be torn down individually at any time via ref.Destroy()
```

**Reliability Guarantees:**
- Signal writes **are allowed** inside `rt.Effect` (`flagAllowWrites`). Wrapping the initial synchronous run in `rt.Batch` ensures self-writes settle cleanly in FIFO waves after dependency tracking completes.
- `rt.OnCleanup(fn)` binds to the currently executing `Effect` / `Watch` on `rt` (including inside composable helper functions and `rt.UntrackDo` blocks, while panicking if called outside synchronous execution on `rt`, during the notification phase, inside a `Computed`/`LinkedSignal` derivation, or inside a cleanup callback itself). Registering a single cleanup allocates **0 extra heap objects**; calling `rt.OnCleanup` multiple times within the same run chains all registered cleanups in order (with `defer` protection so later cleanups still run even if an earlier one panics).
- Passing a `DestroyRef` created by a different `*Runtime` into `EffectOptions` or `ResourceOptions` immediately panics with `"signals: DestroyRef belongs to a different Runtime"`.
- If an `Effect` panics during its initial constructor run, it automatically detaches from all signals read prior to the panic so no unreachable zombie subscriber leaks.
- `DestroyRef.Destroy()` isolates panics across callbacks: even if one teardown panics, all remaining `Effect` disconnections and `Resource` context cancellations still execute before the first panic is re-thrown.

#### Low-Level Framework Primitive: `rt.CreateWatch`
When building custom component renderers with per-component dirty queues instead of `rt`'s default `Effect` queue, use `rt.CreateWatch`:

```go
w := rt.CreateWatch(
    func() {
        renderComponentView()
    },
    func(dirtyWatch *signals.Watch) {
        // Invoked during the Push notification phase!
        // Never read/write signals or call dirtyWatch.Run() / dirtyWatch.Destroy() synchronously here — only enqueue dirtyWatch.
        renderQueue = append(renderQueue, dirtyWatch)
    },
    false, // allowSignalWrites: typically false for pure view renderers
)
defer w.Destroy()

w.Run() // CreateWatch does NOT run automatically; call w.Run() or w.Notify() to start tracking
```

### 2.6 `Untrack` & `UntrackDo`: Non-Reactive Reads

Use `rt.Untrack` (returning a value) or `rt.UntrackDo` (void block) to read signals inside a `Computed` or `Effect` without subscribing to them on `rt`:

```go
// 1. Value-returning: pass a .Get method value directly
msg := rt.NewComputed(func() string {
    // Recomputes only when activeTab changes; changes to loggerLevel are ignored
    return fmt.Sprintf("[%s] tab=%s", rt.Untrack(loggerLevel.Get), activeTab.Get())
})

// 2. Void callback block (commonly used in Effect to read-modify-write another Signal without self-tracking)
rt.Effect(func() {
    ev := incomingEvent.Get()
    rt.UntrackDo(func() {
        eventCount.Set(eventCount.Get() + 1) // Does not subscribe the outer Effect to eventCount
    })
    _ = ev
})
```

> **Architecture Note — `rt.Untrack` vs. Internal Hook Isolation (`rt.pauseReactiveContext`)**:
> - `rt.Untrack` / `rt.UntrackDo` **only disables signal dependency tracking** (`rt.activeConsumer = nil`) while **keeping the current `Effect` / `Watch` scope (`rt.executingWatch`) active**, so calling `rt.OnCleanup(fn)` inside an `rt.UntrackDo` block within an `rt.Effect` still works as expected.
> - In Angular, `effect((onCleanup) => ...)` passes `onCleanup` as a local parameter, so external hooks like `equal` cannot access it lexically and `untracked(...)` alone is sufficient. Because `signals` exposes `rt.OnCleanup(fn)` as a method on `*Runtime`, node-level and runtime callbacks (`EqualFn`, `LinkedSignalOptions.Set`, `DestroyRef` teardowns, cleanup execution, owner-goroutine `SetScheduler` wakeups, and `ScheduleAsync` inbox draining) use internal `rt.pauseReactiveContext()` to clear **both** `rt.activeConsumer` and `rt.executingWatch` — ensuring accidental `rt.OnCleanup` calls inside comparators or hooks panic immediately instead of silently attaching to a caller `Effect`.

### 2.7 `Batch`, `Flush`, & `SetScheduler`: Five Standard Flushing Patterns

`rt.Flush()` performs two jobs in order: **① drains pending background `ScheduleAsync` / `Resource` callbacks from `rt`'s inbox; ② executes all dirty `Effect`s in FIFO waves until the graph is quiescent**.

Depending on your application architecture, there are **5 standard patterns** for driving `rt.Flush()`:

| Pattern | `Scheduler` Configuration | Manual `rt.Flush()` Needed? | Typical Application Type |
| --- | --- | --- | --- |
| **1. Pure Single-Goroutine Sync** | Omit (`nil` default) | **No** (auto-flushes on every `Set`) | Synchronous domain logic, CLI tools, unit tests |
| **2. Coalesced Multi-Signal Writes** | Omit (or any mode) | **No** (`rt.Batch` flushes on exit) | Updating several related signals atomically |
| **3. Channel Wakeup Event Loop** | Non-blocking send to `wakeCh` | **Write once in owner `select` loop** | Servers, Actors, TUIs using `Resource` / `ScheduleAsync` |
| **4. Fixed-Rate Frame / Game Tick** | No-op `func(_ func()) {}` | **Call once per frame tick** | 60/120 FPS game loops (e.g. Ebitengine), fixed-tick renderers |
| **5. Host Main-Thread Queue** | Enqueue onto host loop (e.g. `queueMicrotask`) | **Host loop invokes `rt.Flush()`** | Browser WebAssembly, native GUI toolkits (`RunOnMain`) |

---

#### Pattern 1: Pure Single-Goroutine Default Mode (Synchronous Auto-Flush)
When you have no background goroutines (no `Resource` / `ScheduleAsync`) and no custom `Scheduler` installed, every state-changing `Signal.Set` / `Update` **automatically runs `rt.Flush()` before returning**, making side-effects immediately observable:

```go
rt := signals.NewRuntime() // Default mode: no Scheduler and no manual rt.Flush() required
count := rt.NewSignal(0)
rt.Effect(func() {
    fmt.Println("count =", count.Get())
})
count.Set(1) // Auto-flushes before returning; immediately prints "count = 1"
```

#### Pattern 2: Coalescing Same-Goroutine Writes (`rt.Batch`)
Use `rt.Batch` (nestable to arbitrary depth) to mutate multiple related signals and run downstream `Effect`s only once at the exit of the outermost `Batch`:

```go
rt.Batch(func() {
    x.Set(10)
    y.Set(20)
    z.Set(30)
}) // Dirty Effects and any async inbox items on rt flush (or notify Scheduler) once here!
```

#### Pattern 3: Event-Driven "Doorbell" Loop (`chan` + `rt.Flush()` — Most Common for Async I/O)
When using `Resource` or `ScheduleAsync`, background goroutines can finish at any moment. Your owning goroutine sleeps at `0` CPU when idle and runs `rt.Flush()` whenever the buffered wakeup channel ("doorbell") rings:

```go
// onSchedule fires at most ONCE per pending cycle (atomic generation-tagged coalescing) until rt.Flush() runs.
// Note: flush passed to onSchedule is pre-bound once at NewRuntime() (0 closure allocs per wakeup!).
wakeCh := make(chan struct{}, 1)
rt := signals.NewRuntime(signals.RuntimeOptions{
    Scheduler: func(_ func()) {
        // "Ring the doorbell": non-blocking send; coalesces if a wakeup is already buffered
        select {
        case wakeCh <- struct{}{}:
        default:
        }
    },
})

// Inside rt's owning goroutine event loop (the ONLY place you write rt.Flush()):
for {
    select {
    case <-wakeCh:
        rt.Flush() // Drains rt.ScheduleAsync/Resource inbox first, then flushes dirty Effects in FIFO waves
    case <-quitCh:
        return
    }
}
```

> [!WARNING]
> **Why can't `Scheduler` just call `flush()` directly when `Resource` or `ScheduleAsync` is used?**
> Pay attention to **which goroutine executes `Scheduler`**: when a `Resource` background `loader` goroutine (say Goroutine 99) finishes and posts its result, **`Scheduler` is invoked directly on Goroutine 99**!
> - If `Scheduler` called `flush()` synchronously (`Scheduler: func(flush func()) { flush() }`), **background Goroutine 99 would execute `rt.Flush()` directly on your lock-free graph**, racing against your owning Goroutine 1 (and immediately panicking with `*CrossGoroutineError` under `-race` or `-tags=sigdebug`).
> - In Go, Goroutine 99 cannot hijack Goroutine 1's call stack remotely. Therefore, `Scheduler` must only **ring a thread-safe doorbell** (e.g., send to `wakeCh` or post to a UI main-thread queue), while `rt`'s owning goroutine is the sole goroutine that executes `rt.Flush()`.

#### Pattern 4: Fixed-Rate Game / Render Tick (Polling `rt.Flush()` Once per Frame)
In a 60/120 FPS game loop where the main goroutine already ticks every 16.6ms, you don't even need a wakeup channel: install a no-op `Scheduler` to disable eager per-`Set` flushing, and call `rt.Flush()` once per frame tick to settle all input mutations and completed background `Resource` loads together:

```go
rt := signals.NewRuntime(signals.RuntimeOptions{
    // Suppress immediate auto-flush on Signal.Set; defer everything to the frame tick
    Scheduler: func(_ func()) {},
})

// Called every frame on the game's main goroutine:
func (g *Game) Update() error {
    handlePlayerInput(g) // Multiple Signal.Set calls only mark dirty flags without running Effects mid-frame
    rt.Flush()           // Settles all async deliveries + dirty Effects once per frame
    return nil
}
```

#### Pattern 5: Host Main-Thread Event Queue (Browser WASM / Native GUI Toolkits)
In browser WebAssembly (`GOOS=js GOARCH=wasm`) or GUI toolkits with a built-in main-thread dispatch queue (such as `ui.QueueMain(flush)`), the host runtime already owns the event loop — simply enqueue `rt.Flush` onto the host's microtask or frame queue:

```go
rt := signals.NewRuntime()
flushJS := js.FuncOf(func(_ js.Value, _ []js.Value) any {
    rt.Flush()
    return nil
})
rt.SetScheduler(func(_ func()) {
    // Browser invokes flushJS -> rt.Flush() on the main event loop at the end of the current task
    js.Global().Call("queueMicrotask", flushJS)
})
```

> **Panic-Safe Queue Preservation & Auto-Rewake**: If the first `Effect` or `ScheduleAsync` callback inside `rt.Flush()` panics and your event loop `recover()`s it, remaining unexecuted `Effect`s and inbox deliveries in that batch are **never lost or zombied** — they are restored to the head of `rt`'s queue in exact FIFO order, and `rt`'s scheduler is automatically re-notified for the next tick. Runaway self-triggering cycles exceeding `100,000` flush iterations panic with `"signals: possible infinite effect update loop detected"`.

---

## 3. Concurrency Model & Cross-Goroutine Patterns

### 3.1 Per-`Runtime` Single-Goroutine Ownership Contract & Thread-Safety Matrix

Concurrency in `signals` operates at two distinct levels:
1. **Between different `*Runtime` instances**: Completely isolated and parallel-safe. Any number of goroutines may each create and run their own `rt := signals.NewRuntime()` simultaneously without locks.
2. **Within a single `*Runtime` instance**: That `Runtime` and all primitives created from it belong strictly to **one owning goroutine**:

| Operation / API (on a given `rt`) | `rt`'s Owning Goroutine | Other Goroutines (incl. `Resource` `loader`) |
| --- | :---: | :---: |
| `rt.NewSignal` / `Get` / `Set` / `Update` / `AsReadonly` | ✅ Safe | ❌ **Forbidden** (unsynchronized data race) |
| `rt.NewComputed` / `Get` | ✅ Safe | ❌ **Forbidden** (`Get` mutates links and memoized state) |
| `rt.NewLinkedSignal*` / `Get` / `Set` / `Update` | ✅ Safe | ❌ **Forbidden** |
| `rt.Effect` / `rt.OnCleanup` / `rt.CreateWatch` / `rt.NewDestroyRef` / `rt.Batch` | ✅ Safe | ❌ **Forbidden** |
| `rt.Flush()` / `rt.SetScheduler(...)` | ✅ Safe | ❌ **Forbidden** (`rt.Flush` must run on `rt`'s owning goroutine) |
| **`rt.ScheduleAsync(fn func())`** | ✅ Safe | ✅ **Thread-safe from ANY goroutine!** |
| `rt.NewResource*` `params` callback | ✅ Runs synchronously on `rt`'s owning goroutine | — |
| `rt.NewResource*` `loader(ctx, req)` callback | — | ✅ Runs concurrently in a background goroutine (never read/write signals or call `NewRuntime` inside!) |

### 3.2 Reading Reactive State for Background Work

Background goroutines must **never** hold `*Signal[T]` and call `s.Get()` directly (even read-only access races with multi-word value writes and graph mutations). Always **read plain Go value snapshots on `rt`'s owning goroutine** and pass plain values into worker goroutines:

```go
// ✅ Correct: capture plain Go value snapshots on rt's owning goroutine first
endpoint := apiEndpointSig.Get()
timeout := timeoutSig.Get()

go func(url string, d time.Duration) {
    res, err := doHTTPRequest(url, d)
    rt.ScheduleAsync(func() {
        // Safely mutates signals on rt's owning goroutine during rt.Flush()
        if err != nil {
            errSig.Set(err)
            return
        }
        dataSig.Set(res)
    })
}(endpoint, timeout)
```

### 3.3 Pattern 1: `rt.ScheduleAsync` + `rt.SetScheduler` + `rt.Flush` Event Loop

`rt.ScheduleAsync(fn)` bridges arbitrary background goroutines (network readers, timers, file watchers, WebSocket loops) back to `rt`'s owning goroutine:

1. A worker goroutine calls `rt.ScheduleAsync(func() { ... })`, appending the callback to `rt.inboxActive` and setting `rt.hasInbox = true`.
2. If a scheduler is configured on `rt`, `rt.ScheduleAsync` wakes `rt`'s event loop (coalescing concurrent bursts into a single wake signal with `0` closure allocations).
3. `rt`'s owning goroutine runs `rt.Flush()`, swapping out the inbox buffer in O(1), executing all callbacks on the owning goroutine, and flushing all resulting dirty `Effect`s in the same tick.

### 3.4 Pattern 2: `Resource` Declarative Concurrent Loaders

For reactive async data fetching ("track reactive params -> cancel stale in-flight request -> run background goroutine loader -> deliver result to `rt`'s reactive state"), use `rt.NewResource` or `rt.NewResourceWithOpt`.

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

#### Usage with Idle Opt-Out (`rt.NewResourceWithOpt`)

```go
destroyRef := rt.NewDestroyRef()
defer destroyRef.Destroy()

keyword := rt.NewSignal("")

searchRes := rt.NewResourceWithOpt(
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

#### Two Ways to Read `Resource` on `rt`'s Owning Goroutine

1. **Idiomatic Go Style: `Get() (T, error)` (Never panics on domain errors — Recommended)**:
   ```go
   items, err := searchRes.Get() // Tracks Error() + Value() reactively (honors ResourceOptions.Equal); returns (DefaultValue, err) in ResourceError
   ```
2. **Angular-Aligned Style: `HasValue()` / `Error()` / `Value()`**:
   - `searchRes.Status()`: `ResourceStatus` (`Idle`, `Loading`, `Reloading`, `Resolved`, `Error`, `Local`)
   - `searchRes.IsLoading()`: `true` when `Loading` or `Reloading`
   - `searchRes.HasValue()`: `true` when holding a valid `Resolved` or `Local` value (`false` in `ResourceError`)
   - `searchRes.Value()`: returns current value (or `DefaultValue` while loading/idle); **panics with `*signals.ResourceValueError` (unwrappable via `errors.Is` / `errors.As`) if read while in `ResourceError`**.
   - *Lazy Projection Footprint*: All five derived `Computed` projections (`Value`, `Status`, `IsLoading`, `Error`, `HasValue`) are initialized lazily on first access (`Get()` only initializes `Error` and `Value`).

#### Manual `Reload()` & Optimistic Local Overrides (`Set` / `Update`)
- `ok := searchRes.Reload()`: Re-triggers the background `loader` for the current params in `ResourceReloading` status while **retaining the previous resolved value (`HasValue() == true`)**. If the reloaded value equals the retained value (per `ResourceOptions.Equal`), `Value()`-only and `Get()`-only `Effect`s do not even re-fire! Returns `false` when `Destroyed`, `Idle`, `Loading`, `Reloading`, opted out without active params, or in `ResourceError` caused by a `params()` panic.
- `searchRes.Set(localItems)` / `searchRes.Update(fn)`: Cancels any in-flight load immediately and switches status to `ResourceLocal` until upstream `params` next changes (`Update` panics with `*signals.ResourceValueError` if called while in `ResourceError`, whereas `Set` overwrites any state).

---

## 4. Debug Single-Goroutine Ownership & Contract Guards (`-race` / `-tags=sigdebug`)

To keep production builds completely free of debug stub calls and no-op `defer`s (preserving Go's AST inliner budget) while catching API contract violations uncompromisingly during development and CI, `signals` mirrors Angular's module layout (`api`, `runtime`, `equality`, `graph`, `signal`, `computed`, `linked_signal`, `untracked`, `watch`, `effect`, `resource`) with **11 paired `<module>.go` and `<module>_debug.go` replacement source files** (with shared error types in `errors.go`; see the [Architectural Boundaries & Anti-Bloat Charter](./design-boundaries.md)):

- **Production Builds (11 `<module>.go` files, `!race && !sigdebug`)**: Compiles pure zero-guard modules where `Runtime` omits all debug fields (**`0 ns`, `0 B`, `0 debug AST nodes`**).
- **Debug / Race Builds (11 `<module>_debug.go` files, `-race` or `-tags=sigdebug`)**: Compiles full-defense replacement modules — automatically locking per-`Runtime` single-goroutine ownership on first reactive operation, blocking `Computed + Untrack` writes/lifecycle calls, blocking nested `Resource`/`Effect`/`Batch`/writes inside `Resource` `params`, blocking `OnCleanup` inside `EqualFn`/`String()`/`Scheduler`/`DestroyRef`, and blocking signal writes inside `EqualFn`/`String()`. On single-threaded `GOOS=js GOARCH=wasm`, ownership checks adapt automatically to `syscall/js` per-event goroutines while preserving `Resource` `loader` guards.

### Goroutine / Thread Ownership Policies (`RuntimeOptions.OwnerCheck`)

Under `-race` or `-tags=sigdebug` (ignored with zero cost in production builds):
- **Default (`OwnerCheck: nil`)**: The first goroutine to invoke a reactive operation on `rt` is **automatically and permanently locked in** as `rt`'s sole legal owner via atomic CAS (supporting Go's standard `NewXxx()` struct constructor + `go x.Loop()` pattern seamlessly).
- **CGo Main-Thread Callbacks / `iter.Pull` / Serial Actor Pools (`OwnerCheck: signals.SerialGoroutines`)**: Disables permanent single-`goid` pinning so rotating goroutines (such as Godot `graphics.gd` CGo `extram` callbacks, Cocoa/GTK main-thread callbacks, `iter.Pull` coroutines, or serial actor handoffs) can take turns serially while concurrent overlapping calls and `Resource` `loader` accesses remain strictly forbidden.
- **Custom OS Main-Thread Guard (`OwnerCheck: isMainOSThread`)**: Invokes your custom `func() bool` predicate on every reactive operation alongside active concurrent-call exclusion, catching off-thread access even when `rt` is idle between frames.

Any violation immediately panics with a structured `*signals.CrossGoroutineError` (inspectable via `errors.As`):
1. **Direct reactive calls on `rt` from any non-owning goroutine** (caught 100% of the time, even when `rt`'s owning goroutine is idle in `select`):
   `signals: illegal cross-goroutine reactive access Signal.Set ("counter") from goroutine 34 (owned by goroutine 1); use Resource or ScheduleAsync`
2. **Direct reactive reads/writes inside a `Resource` background `loader`** (caught 100% of the time under `-race` / `-tags=sigdebug`):
   `signals: illegal reactive access Signal.Get ("token") inside Resource background loader (goroutine 21); read reactive dependencies in Resource params and deliver updates via return value or ScheduleAsync`

---

## 5. Memory Layout, Zero-Allocation Mechanics, & Benchmarks

### 64-Bit Struct Footprint Budget

| Struct | Exact Size (64-bit) | Creation Heap Allocs | Architectural Notes |
| --- | :---: | :---: | --- |
| `producerNode` | **56 B** | — | `rt *Runtime` at offset 0 + compact `uint8` flags + `uint8` state + `O(1)` `lastTrackID uint32` dedup |
| `dependencyLink` | **48 B** | 0 (inline for ≤2 deps) | Intrusive node shared by forward dependency list and reverse live-subscriber list |
| `Signal[int]` | **72 B** | **1 alloc** | Single heap object embedding `producerNode` + typed `T` value + `EqualFn[T]` |
| `consumerNode` | **200 B** | — | `producerNode` embedded at byte offset 0 + 2-slot `inlineLinks` pool + `freeLinks` freelist |
| `Computed[int]` | **240 B** | **1 alloc** | Lazy evaluation; zero reverse pointers while non-live |
| `EffectRef` | **224 B** | **1 alloc** | Inlines `Watch` directly + static `enqueueDefaultEffect` (`0` closure allocs) |
| `DestroyRef` | **40 B** | **1 alloc** | Bound `rt *Runtime` + lightweight LIFO teardown slice |
| `ReadonlySignal[T]` / `ReadonlyResource[T]` | **16 B (value)** | **0 allocs** | `AsReadonly()` returns a stack-allocated interface view |

### Benchmarks (Apple M2, `darwin/arm64`, Go 1.27)

| Benchmark | Time / Op | Bytes / Op | Allocs / Op |
| --- | :---: | :---: | :---: |
| `BenchmarkCleanComputedGet` (clean cached derived read) | **3.57 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkSignalSetAndComputedGet` (write + dirty recompute) | **36.55 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkZeroAllocVec3Pipeline` (`Vec3` struct `Signal -> Computed -> Effect` pipeline) | **88.42 ns/op** | **0 B/op** | **0 allocs/op** |

### Tips for `0 allocs/op` Reactive Hot Paths

1. **Prefer value-type structs (`Vec3`, `Rect`, fixed arrays)**: Consumers with ≤2 upstream dependencies use `consumerNode`'s embedded `inlineLinks [2]dependencyLink` with zero heap link allocations; higher-arity consumers recycle detached links via per-node `freeLinks`.
2. **Pre-bound scheduler & double-buffered queue reuse**: `NewRuntime()` pre-binds `rt.flushFn = rt.Flush` once so `SetScheduler` wakeups allocate `0` method-value closures, while both `rt.Flush()` (`effectActive` / `effectSpare`) and `rt.ScheduleAsync` (`inboxActive` / `inboxSpare`) swap backing slices in O(1) and `clear()` references before recycling.
3. **Provide typed `EqualFn[T]` for non-comparable types**: Supplying `Equal: func(a, b MySliceState) bool { ... }` avoids interface boxing in `defaultFallbackEqual`.

---

## 6. Common Pitfalls & FAQ

### Q1: Why didn't mutating a slice element or pointer field in-place trigger my `Effect`?
```go
list := rt.NewSignal([]int{1, 2, 3})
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
Calling `s.Get()` directly inside `rt.Effect` subscribes that `Effect` to `s`, and `s.Set(...)` immediately marks the same `Effect` dirty again.
**Solution**: Use `s.Update(func(v int) int { return v + 1 })` (whose read of `s`'s current value is untracked) or `rt.Untrack(s.Get)`.

### Q3: When do `rt.ScheduleAsync(fn)` callbacks run if `SetScheduler` was not configured?
Without a custom scheduler, `rt.ScheduleAsync` safely enqueues `fn` into `rt`'s inbox without running `rt.Flush()` on the background goroutine (which would violate single-goroutine ownership). The inbox drains on `rt`'s owning goroutine's next explicit `rt.Flush()` call (or next synchronous `Signal.Set` / `rt.Batch` completion). Any application using `Resource` or `ScheduleAsync` should configure `RuntimeOptions.Scheduler` / `rt.SetScheduler` and drive `rt.Flush()` from its main loop.

### Q4: How do I integrate `*signals.Runtime` with the browser event loop under WebAssembly (`GOOS=js GOARCH=wasm`)?
Hook `RuntimeOptions.Scheduler` or `rt.SetScheduler` into `queueMicrotask` or `requestAnimationFrame`:
```go
rt := signals.NewRuntime()
flushJS := js.FuncOf(func(_ js.Value, _ []js.Value) any {
    rt.Flush()
    return nil
})
rt.SetScheduler(func(_ func()) {
    js.Global().Call("queueMicrotask", flushJS)
})
```
All signal mutations within the same DOM event or async callback will automatically coalesce into a single microtask DOM update.

### Q5: Why is `*signals.Runtime` mandatory instead of providing package-level global functions?
Package-level reactive globals (`activeConsumer`, `executingWatch`, global `Flush` queue, global goroutine owner) implicitly bind an entire Go process to a single goroutine — breaking `t.Parallel()` tests, multi-window/multi-session servers, SSR workers, and actor systems. Requiring an explicit `rt := signals.NewRuntime()` guarantees **complete isolation with zero locks** while keeping every primitive's API uniform (`rt.NewSignal`, `rt.NewComputed`, `rt.Effect`, `rt.OnCleanup`, `rt.Flush`).
