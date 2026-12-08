# `github.com/gradii/signals` 详细使用指南与架构手册

[English](./guide.md) | **简体中文** | [架构边界宪章](./design-boundaries.zh-CN.md) | [返回 README](../README.zh-CN.md)

`signals` 是一个面向 Go 1.27+ 的**零第三方依赖、强制显式 `*Runtime` 实例隔离、单协程无锁、零稳态内存分配（`0 allocs/op`）**细粒度响应式状态库（**零可变包级全局变量**）。其核心图算法与原语设计直接对齐 Angular Signals（包含 `Signal`、`Computed`、`LinkedSignal`、`Watch`/`Effect`、`OnCleanup`、`DestroyRef`、`Untrack`、`Batch`/`Flush`/`SetScheduler`），全部封装于显式的 `*signals.Runtime` 实例上，并配套提供面向 Go 并发后台任务的 `Resource` 与 `ScheduleAsync`。

---

## 目录

1. [设计哲学与架构原理](#1-设计哲学与架构原理)
   - [为什么采用显式 `*Runtime` 隔离 + 单协程无锁模型](#11-为什么采用显式-runtime-隔离--单协程无锁模型)
   - [两阶段 Push-Pull（推-拉）无闪烁算法](#12-两阶段-push-pull推-拉无闪烁算法)
   - [Live 与 Non-Live 节点生命周期与自动 GC](#13-live-与-non-live-节点生命周期与自动-gc)
2. [核心响应式原语详解](#2-核心响应式原语详解)
   - [`Runtime`、`Signal` 与 `ReadonlySignal`：隔离图实例与可写基础状态](#21-runtimesignal-与-readonlysignal隔离图实例与可写基础状态)
   - [相等性判定三层策略（`EqualFn`）](#22-相等性判定三层策略equalfn)
   - [`Computed`：惰性纯派生信号](#23-computed惰性纯派生信号)
   - [`LinkedSignal`：随上游自动重置的可写派生信号](#24-linkedsignal随上游自动重置的可写派生信号)
   - [`Effect`、`OnCleanup`、`DestroyRef` 与底层 `CreateWatch`](#25-effectoncleanupdestroyref-与底层-createwatch)
   - [`Untrack` 与 `UntrackDo`：无追踪读取](#26-untrack-与-untrackdo无追踪读取)
   - [`Batch`、`Flush` 与 `SetScheduler`：五种刷新用法全解](#27-batchflush-与-setscheduler五种刷新用法全解)
3. [并发模型与跨 Goroutine 编程规范](#3-并发模型与跨-goroutine-编程规范)
   - [`Runtime` 级单协程所有权契约与 API 协程安全速查表](#31-runtime-级单协程所有权契约与-api-协程安全速查表)
   - [后台 Goroutine 如何安全读取状态](#32-后台-goroutine-如何安全读取状态)
   - [方式一：`rt.ScheduleAsync` + `rt.SetScheduler` + `rt.Flush` 事件循环](#33-方式一rtscheduleasync--rtsetscheduler--rtflush-事件循环)
   - [方式二：`Resource` 声明式并发异步加载器](#34-方式二resource-声明式并发异步加载器)
4. [调试期单协程所有权守卫（`-race` / `-tags=sigdebug`）](#4-调试期单协程所有权守卫-race---tagssigdebug)
5. [内存布局、零分配机制与性能基准](#5-内存布局零分配机制与性能基准)
6. [常见陷阱与 FAQ](#6-常见陷阱与-faq)

---

## 1. 设计哲学与架构原理

### 1.1 为什么采用显式 `*Runtime` 隔离 + 单协程无锁模型

在 UI 渲染引擎、WebAssembly 前端应用、游戏主循环（60/120 FPS tick）、TUI 会话循环（如 BubbleTea）以及 Actor 模型的单协程状态机中，单个会话内 99% 的高频状态派生与副作用都在**同一个事件循环协程**上同步完成。

与此同时，真实的 Go 进程往往需要**在多个独立 Goroutine 中并行运行多套互不相干的响应式状态图**（例如 `t.Parallel()` 并发单元测试、多连接 SSH/TUI 服务、SSR 每请求渲染协程、独立 Actor 协程）。如果使用包级全局变量保存追踪上下文和刷新队列，整个进程就会被死锁在单一协程上；反之，如果在每个 `Signal` 节点内塞入读写锁（`sync.RWMutex`），又会让节点体积翻倍并拖慢每一次读取。

因此，`signals` 采用**强制显式 `*signals.Runtime`（`rt := signals.NewRuntime()`）**将两者完美兼顾：

- **全包零可变全局状态**：所有依赖追踪游标（`activeConsumer`、`executingWatch`）、图纪元（`graphEpoch`）、脏 `Effect` 队列、帧调度器、调试期协程守卫以及异步投递信箱全部内聚于 `*signals.Runtime` 实例中。**不同 `Runtime` 实例之间零共享可变状态**，可在任意多个 Goroutine 中完全并行无锁运行。
- **单个 `Runtime` 内部 100% 单协程无锁**：在同一个 `Runtime` 内，所有节点读写、依赖追踪、版本号比对与 `rt.Flush()` 均在其所属协程上运行，无任何锁或原子写开销。
- **跨协程 I/O 走显式信箱边界**：每个 `Runtime` 内部**唯一的一把互斥锁**仅用于保护该 `Runtime` 的双缓冲异步投递信箱（`rt.ScheduleAsync` / `rt.NewResource` 完成回传），且平时由原子布尔标志 `hasInbox` 短路——没有跨协程投递时，`rt.Flush()` 连这把锁都不会触碰。

### 1.2 两阶段 Push-Pull（推-拉）无闪烁算法

在每个 `Runtime` 内部，`signals` 通过 **Push（推脏标记）+ Pull（按需拉取版本号验证）** 解决经典的“菱形依赖闪烁（Diamond Glitch）”与“无效重算”问题：

```mermaid
flowchart LR
    A["Signal: count"] --> B["Computed: isEven (count % 2 == 0)"]
    A --> C["Computed: clamped"]
    B --> D["Computed / Effect: summary"]
    C --> D
```

1. **第一阶段：Push（同步推脏通知）**
   当调用 `count.Set(newVal)` 且新旧值不相等时：
   - `count.version++`，同时所属运行时的纪元 `rt.graphEpoch++`。
   - 沿反向活跃订阅链表（`consumersHead`）向下游递归标记 `flagDirty`，并将受影响的活跃 `Watch` / `Effect` 推入 `rt` 的待刷新队列。
   - **注意**：Push 阶段**绝不执行**任何 `Computed` 的计算函数（`rt.inNotificationPhase` 期间在该 `rt` 上读写任何 Signal 都会直接 panic，从根源上杜绝通知期重入）。
2. **第二阶段：Pull（惰性按需拉取验证）**
   当用户代码调用 `summary.Get()`，或 `rt.Flush()` 驱动 `Effect` 执行时：
   - **Runtime 纪元短路**：对于未被 `Effect` 订阅的独立 `Computed`，若其 `lastCleanEpoch == rt.graphEpoch`（自上次确认干净以来该 `rt` 中没有任何 Signal 发生过写入），直接以 ~3.6ns 返回缓存值，无需遍历上游依赖。
   - **逐级版本号轮询（Polling）**：若节点处于 `flagDirty`，它会按依赖顺序检查上游节点的 `version`。假如 `count` 从 `2` 变为 `4`，`isEven` 重算后仍为 `true`，则 `isEven` 的 `version` **不会递增**；若下游消费者仅依赖 `isEven`，轮询发现 `isEven.version` 未变，便直接清除 `flagDirty` 并跳过自身执行！

### 1.3 Live 与 Non-Live 节点生命周期与自动 GC

理解 `signals` 的内存管理只需记住一条规则：**只有活跃的副作用（`Effect` / `Watch` / `Resource`）才会在上游节点挂反向指针**。

| 类型 | 图角色 | 是否需要调用 `Destroy()`？ | GC 行为 |
| --- | --- | --- | --- |
| `Runtime` | 独立响应式图与调度器 | 不需要（停止主循环并销毁在途 `Resource` 即可） | 无外部引用且在途后台 `Resource` 协程退出后整棵图由 Go GC 自动回收 |
| `Signal[T]` | 纯 Producer | 不需要 | 无外部引用且无下游 Live 消费者时自动由 Go GC 回收 |
| `Computed[T]` | Consumer + Producer | **不需要**（也无 `Destroy` 方法） | 未被 `Effect`/`Watch` 观察时属于 **Non-Live** 节点，上游 `Signal` **不持有**指向它的指针，脱离作用域立即被 GC |
| `LinkedSignal[T]` | Consumer + Writable Producer | **不需要** | 与 `Computed` 相同：无下游 Live 消费者时不挂反向边，自动被 GC |
| `EffectRef` / `Watch` | 始终为 **Live** Consumer | **需要**（`ref.Destroy()` 或绑定 `DestroyRef`） | 存活期间挂载在上游 `Signal` 的 `consumersHead` 上；调用 `Destroy()` 后立即断连所有边并可被 GC |
| `Resource[T]` | 内部含一个 Live `Effect` 与后台 `context.Context` | **需要**（`res.Destroy()` 或绑定 `DestroyRef`） | `Destroy()` 会取消正在运行的后台 Goroutine `ctx`、释放 `loader` 引用并断开内部 `Effect` |

---

## 2. 核心响应式原语详解

### 2.1 `Runtime`、`Signal` 与 `ReadonlySignal`：隔离图实例与可写基础状态

所有响应式原语均通过 `*signals.Runtime` 上的方法创建（基于 Go 1.27 结构体泛型方法实现统一的 `rt.*` API，无任何绕过 `Runtime` 的全局构造函数）。在 `nil` 的 `*Runtime` 指针上调用任何方法都会立即触发 `"signals: Runtime cannot be nil"` panic。

```go
// 创建独立隔离的响应式 Runtime（可选传入 RuntimeOptions{Scheduler: ...}）
rt := signals.NewRuntime()

// 创建基础可写 Signal（支持任意类型 T）
count := rt.NewSignal(0)

// 带可选配置创建
user := rt.NewSignal(User{ID: 1, Name: "Ada"}, signals.SignalOptions[User]{
    DebugName: "currentUser",
    Equal: func(a, b User) bool {
        return a.ID == b.ID && a.Name == b.Name
    },
})

// 读取值（若当前处于同一 Runtime 的 Computed / LinkedSignal / Effect 执行栈中，自动建立依赖）
v := count.Get()

// 直接写入新值（若与旧值相等则静默返回，不递增 version 也不触发通知）
count.Set(10)

// 基于旧值计算新值（updater 不能为 nil；读取自身旧值 prev 为无追踪以防自循环，updater 内部读取的其他外部信号仍正常建立依赖）
count.Update(func(prev int) int {
    return prev + 1
})

// 投影为零分配的只读视图 ReadonlySignal[int]（按值返回 16B 接口视图，0 堆分配）
ro := count.AsReadonly()
_ = ro.Get()
```

### 2.2 相等性判定三层策略（`EqualFn`）

每当 `Signal.Set`、`Computed` 重算、`LinkedSignal` 重算或 `Resource.Set` 产出新值时，`signals` 按以下优先级判断新旧值是否相等：

1. **自定义 `EqualFn[T]`（最高优先级）**：若 `Options.Equal != nil`，在隔离的非响应式上下文中调用 `Equal(oldVal, newVal)`。
2. **严格可比较类型零分配快路径（默认快路径）**：在节点创建时通过 `reflect.TypeFor[T]()` 一次性静态判定 `T` 是否为严格可比较类型（布尔、数值、字符串、指针、Channel，或全部字段均严格可比较的 `struct` / `array`）。若是，打上 `flagComparable` 标志，运行时直接走栈上 `any(a) == any(b)`（**0 反射、0 堆分配**，并对 `float32`/`float64` 及自定义浮点别名类型按 Angular `Object.is` 语义将 `NaN == NaN` 视为相等；包含 `interface{}` 字段的结构体会自动排除在快路径之外以避免运行时不可比较动态载荷 panic）。
3. **动态/不可比较类型安全回退**：对于 `slice`、`map`、`func` 或含 `any` 接口字段的复合类型，若未提供自定义 `Equal`，自动回退到安全的类型检查 + `reflect.DeepEqual(a, b)`，绝不会因 `==` 触发运行时 panic。

> **性能建议**：如果 `Signal` 存放的是 `[]T` 或 `map[K]V` 且处于高频更新路径，推荐显式传入自定义 `Equal`（如 `slices.Equal`，或者当你希望每次 `Set` 都强制通知下游时传入 `func(a, b []T) bool { return false }`），从而避开 `reflect.DeepEqual`。

### 2.3 `Computed`：惰性纯派生信号

`Computed[T]` 是绑定在 `rt` 上的**严格只读、惰性求值且带记忆化缓存**的派生信号：

```go
price := rt.NewSignal(100)
qty := rt.NewSignal(2)

total := rt.NewComputed(func() int {
    return price.Get() * qty.Get()
}, signals.SignalOptions[int]{
    DebugName: "cartTotal",
})

// 直到第一次调用 Get() 时，total 的计算函数才会真正执行！
fmt.Println(total.Get()) // 200
fmt.Println(total.Get()) // 200（直接命中缓存，~3.6ns）
```

**关键语义规则：**
- **动态分支依赖自动回收**：若计算函数第 1 次执行了 `if flag.Get() { return a.Get() } else { return b.Get() }`（记录了 `[flag, a]`），当 `flag` 变为 `false` 后第 2 次执行记录了 `[flag, b]`，尾部多余的 `a` 订阅边会自动解绑并回收到节点内联空闲链表中，此后 `a.Set(...)` 不会再惊动该 `Computed`。
- **Panic 异常记忆化与重抛**：若计算函数内部发生业务 panic（`*CrossGoroutineError` 除外），该 panic 值会被缓存，并递增节点 `version`；只要上游依赖未变化，再次 `Get()` 会原样重抛缓存的 panic；一旦上游依赖改变，下次 `Get()` 会重新尝试求值，并可平滑恢复正常或更新为新错误。
- **严格的纯函数禁写约束**：在 `Computed`（及 `LinkedSignal` 派生函数）的求值调用栈内，**绝对禁止向该 `rt` 上的任何 `Signal` / `LinkedSignal` 写入数据或创建 `Resource`**——即便你在里面套了一层 `rt.Untrack` 或 `rt.UntrackDo`，依然会触发 `"signals: cannot write to signals within a computed derivation"` panic。
- **环检测与恢复**：若 `A -> B -> A` 形成循环依赖，`Get()` 会立即 panic `"signals: Detected cycle in computations."`，同时保持 DAG 活跃边一致，后续上游状态更新打破环路后可自动恢复。

### 2.4 `LinkedSignal`：随上游自动重置的可写派生信号

在很多业务场景中，某个状态**平时默认跟随上游数据变化，但在两次上游变化之间允许用户手动临时修改**（例如：切换商品列表时默认选中第一项，用户可手动点选第三项，当商品列表刷新时自动重置或按规则保留已选项）。`LinkedSignal` 正是为此设计的原语。

#### 模式 A：简写模式 `rt.NewLinkedSignal`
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
activeItem.Set("C")           // 手动覆盖
fmt.Println(activeItem.Get()) // "C"

items.Set([]string{"X", "Y"}) // 上游 items 改变 -> 自动重置！
fmt.Println(activeItem.Get()) // "X"
```

#### 模式 B：历史感知模式 `rt.NewLinkedSignalWithPrev`
当重置逻辑需要参考**上一次的源数据与上一次的派生值**时使用：

```go
pageOptions := rt.NewSignal([]int{10, 20, 50})

pageSize := rt.NewLinkedSignalWithPrev(
    pageOptions.Get, // source 函数
    func(opts []int, prev *signals.LinkedPrevious[[]int, int]) int {
        // 首次求值、上次求值处于未覆盖错误态、或此前从未成功计算出合法 Source 时，prev 为 nil
        if prev != nil && slices.Contains(opts, prev.Value) {
            return prev.Value // 若用户之前选的分页大小在新列表里依然合法，予以保留
        }
        return opts[0]
    },
)
```

> **重要内存约定**：为了做到每次重算 **`0 allocs/op`**，传给 `computation` 的 `prev *LinkedPrevious[S, D]` 指针指向节点内部复用的内联槽位，且在 `computation` 返回后立即清零以防旧引用阻碍 GC。**该指针仅在本次 `computation` 调用期间有效**；如果你需要跨调用保存快照，请解引用拷贝值（`snapshot := *prev`）。

#### 模式 C：`LinkedSignalOptions.Set` 写入拦截器（双向转换 / 范围钳制）
通过配置 `Set: func(newVal D, rawSet func(D))`，可以在用户调用 `Set` / `Update` 时拦截写入：既可以调用 `rawSet(clampedVal)` 修改本地覆盖值，也可以直接反向写入上游 `Signal` 实现双向同步：

```go
celsius := rt.NewSignal(0.0)
fahrenheit := rt.NewLinkedSignal(
    func() float64 { return celsius.Get()*1.8 + 32 },
    signals.LinkedSignalOptions[float64]{
        Set: func(newF float64, rawSet func(float64)) {
            if newF < -459.67 {
                rawSet(-459.67) // 低于绝对零度时仅钳制本地值
                return
            }
            celsius.Set((newF - 32) / 1.8) // 反向写回上游 celsius
        },
    },
)
```

### 2.5 `Effect`、`OnCleanup`、`DestroyRef` 与底层 `CreateWatch`

#### `rt.Effect` 与清理回调 `rt.OnCleanup`
`rt.Effect` 创建后会**在隐式 `rt.Batch` 中立即同步执行第一次**以收集初始依赖，之后每当该 `rt` 上依赖的信号发生实质变化时重新执行：

```go
destroyRef := rt.NewDestroyRef()
defer destroyRef.Destroy() // LIFO 逆序销毁所有绑定的 Effect 与 Resource

query := rt.NewSignal("golang")

ref := rt.Effect(func() {
    q := query.Get()
    timer := time.NewTimer(300 * time.Millisecond)

    // rt.OnCleanup 会在下一次该 Effect 重跑前，或调用 Destroy() 时无追踪地执行一次
    rt.OnCleanup(func() {
        timer.Stop()
    })
    _ = q
}, signals.EffectOptions{
    DestroyRef: destroyRef,
    DebugName:  "searchDebounceEffect",
})
_ = ref // 也可随时单独调用 ref.Destroy()
```

**`Effect` 与 `DestroyRef` 的可靠性保障：**
- `rt.Effect` 内部**允许**写入其他 `Signal`（`flagAllowWrites`）。首次同步执行包裹在 `rt.Batch` 中，因此自触发的写入会在首次依赖收集完整结束后按 FIFO 波次干净收敛。
- `rt.OnCleanup(fn)` 自动绑定到 `rt` 当前正在同步执行的 `Effect` / `Watch`（支持在可组合 helper 函数与 `rt.UntrackDo` 内部直接调用；在该 `rt` 的同步执行期外、通知阶段、`Computed`/`LinkedSignal` 派生栈内或清理函数自身内部调用均会直接 panic）。单次注册保持 **0 额外堆分配**；同一轮内若多次调用 `rt.OnCleanup(...)`，所有已注册的清理函数会按顺序链式执行（即使前一个清理函数 panic，后续清理函数依然由 `defer` 保障运行）。
- 若将另一个 `*Runtime` 创建的 `DestroyRef` 传给当前 `rt.Effect` 或 `rt.NewResource*`，会立即触发 `"signals: DestroyRef belongs to a different Runtime"` panic，杜绝跨实例错绑。
- 若 `Effect` 在构造期的首次同步执行就发生 panic，运行时会自动将其从已读取的 `Signal` 上解绑销毁，绝不留下无法被调用方清理的“幽灵订阅”。
- `DestroyRef.Destroy()` 具备**异常隔离**：即使其中某个销毁回调发生 panic，排在后面的其余 `Effect` 断连与 `Resource` Context 取消回调依然会全部执行完毕，最后再重抛第一个捕获到的 panic。

#### 底层框架原语 `rt.CreateWatch`
如果你正在基于 `signals` 构建自己的 UI 组件渲染器（例如让每个组件视图拥有独立的脏渲染队列，而不是走 `rt` 默认的 `Effect` 队列），可直接使用底层 `rt.CreateWatch`：

```go
w := rt.CreateWatch(
    func() {
        renderComponentView()
    },
    func(dirtyWatch *signals.Watch) {
        // 注意：此回调在 Push 通知阶段执行！
        // 严禁在此处同步读写 Signal、调用 dirtyWatch.Run() 或 dirtyWatch.Destroy()，只能将其入队！
        renderQueue = append(renderQueue, dirtyWatch)
    },
    false, // allowSignalWrites：渲染函数通常设为 false 禁止渲染期改状态
)
defer w.Destroy()

w.Run() // CreateWatch 默认不自动执行首次运行，需显式调用 w.Run() 或 w.Notify() 启动追踪
```

### 2.6 `Untrack` 与 `UntrackDo`：无追踪读取

当你在 `Computed` 或 `Effect` 中只想读取某个 `Signal` 的当前快照值，但**不希望该 `Signal` 变化时触发当前消费者重跑**，使用 `rt.Untrack`（有返回值）或 `rt.UntrackDo`（无返回值）：

```go
// 1. 有返回值：直接传入 .Get 方法引用最简洁
msg := rt.NewComputed(func() string {
    // 只有 activeTab 改变才重算；loggerLevel 改变不会触发重算
    return fmt.Sprintf("[%s] tab=%s", rt.Untrack(loggerLevel.Get), activeTab.Get())
})

// 2. 无返回值代码块（常用于 Effect 内读取辅助状态并写入另一 Signal）
rt.Effect(func() {
    ev := incomingEvent.Get()
    rt.UntrackDo(func() {
        eventCount.Set(eventCount.Get() + 1) // 读取 eventCount.Get() 不会被外层 Effect 追踪，避免自循环！
    })
    _ = ev
})
```

> **架构设计说明 —— 为什么 `rt.Untrack` 与内部钩子隔离（`rt.pauseReactiveContext`）不同？**
> - `rt.Untrack` / `rt.UntrackDo` **只关闭“信号依赖追踪”**（`rt.activeConsumer = nil`），**刻意保留当前正在运行的 `Effect` / `Watch` 作用域**（`rt.executingWatch`），从而保证在 `rt.Effect` 的 `rt.UntrackDo` 块内部调用 `rt.OnCleanup(fn)` 依然能正常注册到外层 `Effect`。
> - Angular 采用局部传参 `effect((onCleanup) => ...)`，外部比较器（如 `equal`）从词法作用域上拿不到 `onCleanup`，因此单靠 `untracked(...)` 就够了；而本库将 `rt.OnCleanup(fn)` 暴露在 `*Runtime` 上，因此节点级配置与运行时回调（`EqualFn`、`LinkedSignalOptions.Set`、`DestroyRef` 销毁、清理函数执行、所属协程触发的 `SetScheduler` 回调、`ScheduleAsync` 信箱消费）内部统一使用 `rt.pauseReactiveContext()` **同时清空 `rt.activeConsumer` 与 `rt.executingWatch`**——防止比较器或钩子中误调 `rt.OnCleanup` 时偷偷挂到调用方 `Effect` 上，而是立即触发 panic。

### 2.7 `Batch`、`Flush` 与 `SetScheduler`：五种刷新用法全解

`rt.Flush()` 的职责只有两件事：**① 排空后台 `ScheduleAsync` / `Resource` 投递进信箱的回调；② 按 FIFO 波次跑完所有脏 `Effect` 直至全图静止（Quiescent）**。

根据你的程序形态，`rt.Flush()` 一共有 **5 种标准用法**：

| 场景 | `Scheduler` 配置 | 是否需要手动调 `rt.Flush()`？ | 适用程序形态 |
| --- | --- | --- | --- |
| **用法 1：纯单协程同步模式** | 不传（默认 `nil`） | **不需要**（每次 `Set` 自动刷） | 纯同步状态计算、CLI、普通单测 |
| **用法 2：批量合并多次写入** | 不传（或任意模式） | **不需要**（`rt.Batch` 退出自动刷） | 同时修改多个关联 Signal 避免中间态重复跑 Effect |
| **用法 3：门铃唤醒事件循环** | 非阻塞写 `wakeCh` | **主循环 `select` 中写 1 次** | 使用了 `Resource` / `ScheduleAsync` 的服务、Actor、TUI |
| **用法 4：固定帧率（Tick）驱动** | 空函数 `func(_ func()) {}` | **每帧 Tick 开头固定调 1 次** | 60/120 FPS 游戏主循环（如 Ebitengine）、固定帧渲染器 |
| **用法 5：宿主主线程队列托管** | 投递至宿主队列（如 `queueMicrotask`） | **宿主事件循环自动回调 `rt.Flush()`** | 浏览器 WebAssembly、自带 `RunOnMain` 队列的原生 GUI |

---

#### 用法 1：纯单协程默认模式（同步自动刷新，零配置）
当没有后台协程（不使用 `Resource` / `ScheduleAsync`）且未配置 `Scheduler` 时，每次 `Signal.Set` / `Update` 改变值后都会在返回前**自动同步执行 `rt.Flush()`**，副作用立即可见：

```go
rt := signals.NewRuntime() // 默认模式：无需配置 Scheduler，也无需手动调用 rt.Flush()
count := rt.NewSignal(0)
rt.Effect(func() {
    fmt.Println("count =", count.Get())
})
count.Set(1) // 返回前已自动完成 Flush，立刻打印 "count = 1"
```

#### 用法 2：同协程批量合并写入（`rt.Batch`）
若要一次性修改多个关联 `Signal` 而只让下游 `Effect` 刷新 1 次，使用 `rt.Batch`（支持任意层嵌套，仅在最外层 `Batch` 退出时统一触发一次刷新或调度唤醒）：

```go
rt.Batch(func() {
    x.Set(10)
    y.Set(20)
    z.Set(30)
}) // 此处该 rt 上所有脏 Effect 与期间到达的异步信箱仅合并执行 1 轮！
```

#### 用法 3：事件驱动“门铃唤醒”模式（`chan` + 主循环 `rt.Flush()` —— 并发异步最常用）
当使用了 `Resource` 或 `ScheduleAsync` 时，后台任务随时可能完成；平时没有事件时主协程阻塞休眠（`0` CPU 空转），收到门铃通知后由主协程亲自调用 `rt.Flush()`：

```go
// onSchedule 在每个待刷新周期只会触发【一次】（带代数的原子合并），直到 rt.Flush() 被调用后才重新武装；
// 传给回调的 flush 函数在 NewRuntime() 时一次性预绑定（每次唤醒 0 闭包分配！）。
wakeCh := make(chan struct{}, 1)
rt := signals.NewRuntime(signals.RuntimeOptions{
    Scheduler: func(_ func()) {
        // “按门铃”：非阻塞发信号，若管道里已经有未读信号则直接合并跳过
        select {
        case wakeCh <- struct{}{}:
        default:
        }
    },
})

// 在该 rt 所属主协程的事件循环中（全程序只需写这 1 处 rt.Flush()）：
for {
    select {
    case <-wakeCh:
        rt.Flush() // 先排空所有后台 rt.ScheduleAsync/Resource 投递，再按 FIFO 波次跑完所有脏 Effect
    case <-quitCh:
        return
    }
}
```

> [!WARNING]
> **为什么有后台任务时，不能在 `Scheduler` 里直接写 `flush()`（或为什么默认不自动跨协程 `Flush`）？**
> 请注意**是谁在执行 `Scheduler` 函数体**：当 `Resource` 的后台 `loader` 协程（例如 Goroutine 99）加载完毕投递结果时，**`Scheduler` 回调是直接在 Goroutine 99 上被调用的**！
> - 如果在 `Scheduler` 里直接调用 `flush()`，就等于让**后台 Goroutine 99 直接闯入无锁响应式图执行 `rt.Flush()`**，与正在读写的主 Goroutine 1 发生严重的数据竞争（开启 `-race` 或 `-tags=sigdebug` 时会立即抛出 `*CrossGoroutineError` panic）。
> - Go 语言中没有任何机制能让 Goroutine 99 强行借用 Goroutine 1 的栈去跑代码，因此 `Scheduler` 只能负责**“跨协程安全地按门铃（发 channel / 投递事件）”**，真正执行 `rt.Flush()` 的永远必须是 `rt` 所属的主协程自己。

#### 用法 4：固定帧率游戏 / 渲染器模式（每帧 Tick 主动调用 `rt.Flush()`）
在 60/120 FPS 游戏循环中，主协程本来就在按固定节奏每 16.6ms 跑一帧，甚至不需要 `wakeCh`——只需注册一个空 `Scheduler` 关掉 `Signal.Set` 的立即同步刷新，然后在每帧开头统一调一次 `rt.Flush()` 即可把整帧内的输入变更与后台 `Resource` 结果一次性结算完：

```go
rt := signals.NewRuntime(signals.RuntimeOptions{
    // 关闭每次 Set 时的立即同步 Flush，把所有变更攒到帧循环统一结算
    Scheduler: func(_ func()) {},
})

// 游戏引擎每帧回调（始终在游戏主协程执行）：
func (g *Game) Update() error {
    handlePlayerInput(g) // 帧内任意多次 Signal.Set 都只打脏标记，不重复跑 Effect
    rt.Flush()           // 每帧固定结算 1 次（同时收割本帧已完成的后台 Resource / ScheduleAsync）
    return nil
}
```

#### 用法 5：宿主框架主线程事件队列托管（WASM 浏览器 / 原生 GUI）
在浏览器 WebAssembly（`GOOS=js GOARCH=wasm`）或带有主线程派发队列（如 `ui.QueueMain(flush)`）的 GUI 框架中，宿主本身已经帮你写好了主事件循环——你只需在 `Scheduler` 中把刷新动作投递进宿主的微任务或下一帧回调即可：

```go
rt := signals.NewRuntime()
flushJS := js.FuncOf(func(_ js.Value, _ []js.Value) any {
    rt.Flush()
    return nil
})
rt.SetScheduler(func(_ func()) {
    // 浏览器会在当前事件回调结束后，自动在主线程微任务队列调用 flushJS -> rt.Flush()
    js.Global().Call("queueMicrotask", flushJS)
})
```

> **Panic 无损恢复与自动重唤醒保证**：如果在 `rt.Flush()` 过程中排在第 1 个的 `Effect` 或 `ScheduleAsync` 回调发生了 panic 并被主循环 `recover()` 捕获，同批次排在第 2、第 3 个尚未执行的 `Effect` 和后台投递**绝不会丢失或卡死**——它们会按原 FIFO 顺序完整归还至 `rt` 队列头部，且若配置了调度器会自动补发下一帧唤醒通知。若存在死循环互写，`rt.Flush()` 超过 `100,000` 轮迭代后会自动抛出 `"signals: possible infinite effect update loop detected"`。

---

## 3. 并发模型与跨 Goroutine 编程规范

### 3.1 `Runtime` 级单协程所有权契约与 API 协程安全速查表

`signals` 的并发边界分为清晰的两层：
1. **不同 `*Runtime` 实例之间**：**完全隔离、天生并发安全**。任意多个 Goroutine 都可以各自创建并驱动独立的 `rt := signals.NewRuntime()` 并行运行，互不干扰、零锁竞争。
2. **同一个 `*Runtime` 实例内部**：该 `rt` 及其创建的所有原语严格归属于驱动它的**唯一所属 Goroutine（Owning Goroutine）**：

| 操作 / API（针对某一个 `rt`） | `rt` 的所属主 Goroutine | 其他 Goroutine（含 `Resource` 的 `loader`） |
| --- | :---: | :---: |
| `rt.NewSignal` / `Get` / `Set` / `Update` / `AsReadonly` | ✅ 安全 | ❌ **严禁直接调用**（存在无锁数据竞争） |
| `rt.NewComputed` / `Get` | ✅ 安全 | ❌ **严禁直接调用**（`Get` 会修改链表与缓存状态） |
| `rt.NewLinkedSignal*` / `Get` / `Set` / `Update` | ✅ 安全 | ❌ **严禁直接调用** |
| `rt.Effect` / `rt.OnCleanup` / `rt.CreateWatch` / `rt.NewDestroyRef` / `rt.Batch` | ✅ 安全 | ❌ **严禁直接调用** |
| `rt.Flush()` / `rt.SetScheduler(...)` | ✅ 安全 | ❌ **严禁直接调用**（`rt.Flush` 必须在所属主协程执行） |
| **`rt.ScheduleAsync(fn func())`** | ✅ 安全 | ✅ **任意 Goroutine 并发安全！（唯一跨协程写回通道）** |
| `rt.NewResource*` 的 `params` 函数 | ✅ 在 `rt` 所属主协程同步执行 | — |
| `rt.NewResource*` 的 `loader(ctx, req)` 函数 | — | ✅ 在独立后台 Goroutine 并发执行（内部严禁直接读写 Signal 或调用 `NewRuntime`） |

### 3.2 后台 Goroutine 如何安全读取状态

后台 Goroutine **不能**直接持有 `*Signal[T]` 并调用 `s.Get()`（即使只读也不安全，因为所属主协程可能正在写入多字长结构体或修改图状态）。正确做法始终是**在 `rt` 所属主协程读取出普通 Go 值（快照），再将普通值传给后台 Goroutine**：

```go
// ✅ 正确：在 rt 所属主协程先调用 .Get() 取出纯值快照（注意切片/Map 若后台只读应使用不可变替换模式更新 Signal）
endpoint := apiEndpointSig.Get()
timeout := timeoutSig.Get()

go func(url string, d time.Duration) {
    res, err := doHTTPRequest(url, d)
    rt.ScheduleAsync(func() {
        // 回到 rt 所属主协程 rt.Flush() 时再安全写入 Signal！
        if err != nil {
            errSig.Set(err)
            return
        }
        dataSig.Set(res)
    })
}(endpoint, timeout)
```

### 3.3 方式一：`rt.ScheduleAsync` + `rt.SetScheduler` + `rt.Flush` 事件循环

`rt.ScheduleAsync(fn)` 是连接任意后台 Goroutine（网络收包协程、定时器、`fsnotify` 文件监听、WebSocket 读循环等）与目标 `rt` 所属主协程的通用桥梁：

1. 后台协程调用 `rt.ScheduleAsync(func() { ... })`：将闭包压入该 `rt` 的双缓冲 `inboxActive` 切片，将原子标志 `rt.hasInbox` 置为 `true`。
2. 若该 `rt` 已注册调度唤醒钩子，`rt.ScheduleAsync` 会自动触发唤醒回调（多个后台协程并发投递只会合并触发一次唤醒通知，且 0 闭包分配）。
3. `rt` 所属主协程收到唤醒信号后调用 `rt.Flush()`：一次性 O(1) 交换出整批信箱回调在主协程上顺序执行，紧接着在同一帧内将由此引发的所有脏 `Effect` 刷新至静止（Quiescent）。

### 3.4 方式二：`Resource` 声明式并发异步加载器

对于“响应式参数变化 -> 自动取消上一个未完成请求 -> 在后台 Goroutine 发起新请求 -> 结果自动投递回所属 `rt` 的响应式状态”这一最常见的异步数据流，`rt.NewResource` 与 `rt.NewResourceWithOpt` 提供了开箱即用的完整封装。

#### 状态机流转（`ResourceStatus`）

```mermaid
stateDiagram-v2
    [*] --> Idle: params 返回 (zero, false)
    [*] --> Loading: params 返回有效参数
    Idle --> Loading: params 变为有效参数
    Loading --> Resolved: loader 返回 (val, nil)
    Loading --> Error: loader 返回 error / panic 或 params panic
    Loading --> Idle: params 变为 (_, false) 或 Destroy()（自动取消 ctx）
    Resolved --> Reloading: 调用 res.Reload()（期间保留旧 Value）
    Error --> Reloading: loader 错误态下调用 res.Reload()
    Reloading --> Resolved: loader 成功
    Reloading --> Error: loader 失败
    Resolved --> Local: 调用 res.Set(v) / res.Update(fn)
    Local --> Loading: 上游 params 改变
```

#### 基础用法 `rt.NewResource` 与带启停控制的 `rt.NewResourceWithOpt`

```go
destroyRef := rt.NewDestroyRef()
defer destroyRef.Destroy()

keyword := rt.NewSignal("")

// 使用 rt.NewResourceWithOpt 支持在空关键字时停留在 ResourceIdle 状态不发请求
searchRes := rt.NewResourceWithOpt(
    func() (string, bool) {
        q := strings.TrimSpace(keyword.Get())
        if q == "" {
            return "", false // 返回 false -> 进入 ResourceIdle（若之前有在途请求会自动 cancel ctx）
        }
        return q, true
    },
    func(ctx context.Context, req signals.ResourceRequest[string]) ([]string, error) {
        // 此函数在独立后台 Goroutine 中运行！
        // 1. 当 keyword 再次变化、调用 Set() 或 Destroy() 时，ctx 会立即自动取消！
        // 2. req.Params 是纯值快照，req.PreviousStatus 可知晓进入本次加载前的状态
        return queryBackend(ctx, req.Params)
    },
    signals.ResourceOptions[[]string]{
        DefaultValue: []string{},
        DestroyRef:   destroyRef,
        DebugName:    "searchResource",
    },
)
```

#### 在 `rt` 所属主协程消费 `Resource` 的两种风格

1. **Go 惯用风格 `Get() (T, error)`（永不因业务错误 panic，推荐）**：
   ```go
   items, err := searchRes.Get() // 组合追踪 Error() + Value()（遵循 ResourceOptions.Equal 去重）；Error 态返回 (DefaultValue, err)
   ```
2. **Angular 对齐风格 `HasValue()` / `Error()` / `Value()`**：
   - `searchRes.Status()`：返回 `ResourceStatus`（`Idle` / `Loading` / `Reloading` / `Resolved` / `Error` / `Local`）
   - `searchRes.IsLoading()`：`Loading` 或 `Reloading` 时为 `true`
   - `searchRes.HasValue()`：持有有效 `Resolved` 或 `Local` 值时为 `true`（`Error` 态为 `false`）
   - `searchRes.Value()`：正常时返回值（未就绪返回 `DefaultValue`）；**注意：当处于 `ResourceError` 状态时调用 `Value()` 会 panic `*signals.ResourceValueError`（可通过 `errors.Is` / `errors.As` 解包原始 `Err`）**。
   - *内存优化特性*：`Value`、`Status`、`IsLoading`、`Error`、`HasValue` 五个派生 `Computed` 均采用**首次调用按需懒创建**（`Get()` 仅按需初始化 `Error` 与 `Value`）。

#### 手动重载 `Reload()` 与本地乐观更新 `Set()` / `Update()`
- `ok := searchRes.Reload()`：在不改变参数的前提下重新触发后台 `loader`，状态进入 `ResourceReloading`，**加载期间继续保留上一次成功的值（`HasValue() == true`）**；若重载得到的新结果与旧值相等（按 `ResourceOptions.Equal` 判定），仅依赖 `Value()` 或 `Get()` 的下游 `Effect` 甚至不会重复触发！若当前已销毁（`Destroyed`）、处于 `Idle`/`Loading`/`Reloading`、当前参数已退出激活态、或因 `params()` 自身 panic 处于错误态时，`Reload()` 返回 `false`。
- `searchRes.Set(localItems)` / `searchRes.Update(fn)`：立即取消任何在途后台请求，将状态切换为 `ResourceLocal` 并应用本地值（`Update` 在 `ResourceError` 状态调用时会 panic `*signals.ResourceValueError`，而 `Set` 可在任意状态下直接覆盖）。

---

## 4. 调试期单协程所有权与契约校验（`-race` / `-tags=sigdebug`）

为了在保持生产构建像 Angular Signals 一样极简（零空桩调用、零空 `defer`、不消耗 Go AST 内联预算）的同时，在开发与 CI 阶段彻底拦截所有 API 误用，`signals` 对齐 Angular 模块划分（`api`、`runtime`、`equality`、`graph`、`signal`、`computed`、`linked_signal`、`untracked`、`watch`、`effect`、`resource`），采用 **11 组按模块物理隔离的 `<module>.go` 与 `<module>_debug.go` 双源码替代架构**（公共错误位于 `errors.go`，详见 [《架构边界与防膨胀设计宪章》](./design-boundaries.zh-CN.md)）：

- **生产默认编译（11 个 `<module>.go`，`!race && !sigdebug`）**：编译纯净零桩版源码，`Runtime` 不含任何调试字段与空方法桩，热路径 **`0 ns`、`0 B`、`0 AST 调试节点`**。
- **开启 `-race`（如 `go test -race`）或 `-tags=sigdebug`（11 个 `<module>_debug.go`）**：自动切换编译全量契约防御版替代源码！首次调用任意响应式操作时**自动通过原子 CAS 永久锁定所属协程 ID**，同时激活对 `Computed+Untrack` 内写信号/调生命周期、`Resource` `params` 内创建嵌套 `Resource`/`Effect`/`Batch`/写信号、`EqualFn`/`String()`/`Scheduler`/`DestroyRef` 内误调 `OnCleanup`（或在 `EqualFn`/`String()` 内偷写信号）的全量强断言。在单线程 `GOOS=js GOARCH=wasm` 下，会自动兼容浏览器 `js.FuncOf` 每事件协程模型，同时继续保留 `Resource` `loader` 违规拦截。

### 协程 / 线程所有权策略（`RuntimeOptions.OwnerCheck`）

开启 `-race` 或 `-tags=sigdebug` 后（生产构建完全忽略，0 内存与 CPU 开销）：
- **默认模式（`OwnerCheck: nil`）**：第一个在该 `rt` 上执行响应式操作的 Goroutine 会被自动永久锁定为唯一合法宿主（无需任何手动绑定代码，且天然兼容父协程 `NewXxx()` 构造 + 子协程 `go x.Loop()` 的写法）。
- **CGo 主线程回调 / `iter.Pull` / 串行 Actor 接力模式（`OwnerCheck: signals.SerialGoroutines`）**：不永久锁死单个 `goid`，允许不同协程号串行轮流使用 `rt`（适用于 Godot `graphics.gd` 的 CGo `extram` 回调、`gd test`、Cocoa/GTK 原生界面回调、Go `iter.Pull` 协程与 Actor 池），同时通过无锁原子栈计数继续 100% 拦截**多协程并发重入**与 **`Resource` 后台 `loader` 违规访问**。
- **自定义主线程门禁模式（`OwnerCheck: isMainOSThread`）**：传入引擎自带的主线程校验函数 `func() bool`，在允许主线程 CGo 协程号轮换的同时，即便在两帧之间的空闲期（无活跃调用栈）也能当场抓获后台野线程的违规读写。

一旦锁定后，以下两类违规操作会 100% 立即抛出结构化的 `*signals.CrossGoroutineError`（支持 `errors.As`）：
1. **任何非所属 Goroutine 直接调用该 `rt` 的 `Get`、`Set`、`Update`、`Effect`、`Flush` 等 API**（即使所属主协程当时恰好阻塞在 `select` 中空闲休眠，也会 100% 当场拦截）：
   `signals: illegal cross-goroutine reactive access Signal.Set ("counter") from goroutine 34 (owned by goroutine 1); use Resource or ScheduleAsync`
2. **在 `Resource` 的后台 `loader` 函数中直接读写任何 Signal**：
   `signals: illegal reactive access Signal.Get ("token") inside Resource background loader (goroutine 21); read reactive dependencies in Resource params and deliver updates via return value or ScheduleAsync`

---

## 5. 内存布局、零分配机制与性能基准

### 64 位平台核心结构体内存尺寸

| 结构体 | 精确大小（64-bit） | 创建时堆分配次数 | 设计要点 |
| --- | :---: | :---: | --- |
| `producerNode` | **56 B** | — | 偏移 0 内嵌 `rt *Runtime` 指针 + 紧凑位标志 `uint8` + 状态 `uint8` + `O(1)` 追踪去重 `lastTrackID uint32` |
| `dependencyLink` | **48 B** | 0（≤2 依赖时内联） | 双向订阅边与前向依赖边复用同一侵入式节点 |
| `Signal[int]` | **72 B** | **1 alloc** | 单次堆分配，内嵌 `producerNode` + 强类型 `T` 值 + `EqualFn[T]` |
| `consumerNode` | **200 B** | — | `producerNode` 强制偏移 0 嵌入 + 内联 2 槽 `dependencyLink` 池 + 回收自由链表 |
| `Computed[int]` | **240 B** | **1 alloc** | 惰性求值，无下游 Live 观察者时零反向指针 |
| `EffectRef` | **224 B** | **1 alloc** | 内联 `Watch` + 静态 `enqueueDefaultEffect`（0 闭包分配） |
| `DestroyRef` | **40 B** | **1 alloc** | 绑定 `rt *Runtime` + 轻量 LIFO 切片收集器 |
| `ReadonlySignal[T]` / `ReadonlyResource[T]` | **16 B（值类型）** | **0 allocs** | `AsReadonly()` 直接按值返回栈上接口视图 |

### Apple M2（`darwin/arm64`，Go 1.27）实测基准

| Benchmark | 耗时 | 内存分配 | 分配次数 |
| --- | :---: | :---: | :---: |
| `BenchmarkCleanComputedGet`（干净派生信号读取） | **3.57 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkSignalSetAndComputedGet`（写入 + 重算读取） | **36.55 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkZeroAllocVec3Pipeline`（`Vec3` 结构体 `Signal -> Computed -> Effect` 全链路更新） | **88.42 ns/op** | **0 B/op** | **0 allocs/op** |

### 编写零分配（`0 allocs/op`）响应式热路径的技巧

1. **优先使用值类型结构体（如 `Vec3`、`Rect`、定长数组）**：≤2 个上游依赖的 `Computed` 和 `Effect` 直接复用 `consumerNode` 内联的 `inlineLinks [2]dependencyLink`，连边节点都不会发生堆分配；超过 2 个依赖的节点在动态切换分支时也会通过节点自带的 `freeLinks` 空闲链表循环复用已分配的 `dependencyLink`。
2. **预绑定 `flushFn` 与双缓冲队列零分配复用**：`NewRuntime()` 创建时一次性预绑定 `rt.flushFn = rt.Flush`，避免每次 `SetScheduler` 唤醒分配方法值闭包；`rt.Flush()` 的 `effectActive` / `effectSpare` 以及 `rt.ScheduleAsync` 的 `inboxActive` / `inboxSpare` 均采用双缓冲底层数组交换（回收前自动 `clear` 消除悬挂指针），首轮预热后稳态刷新永远 `0 allocs/op`。
3. **非可比较类型显式提供 `EqualFn[T]`**：对于切片或含动态接口的结构体，提供强类型 `Equal: func(a, b MySliceState) bool { ... }` 可彻底消除 `defaultFallbackEqual` 中的 `interface{}` 装箱逃逸。

---

## 6. 常见陷阱与 FAQ

### Q1：就地修改 `Signal` 内部的切片或指针字段为什么没有触发 `Effect`？
```go
list := rt.NewSignal([]int{1, 2, 3})
s := list.Get()
s[0] = 99
list.Set(s) // ⚠️ 注意！s 和信号内部保存的旧切片共享同一底层数组，s[0] 已经被改成了 99，DeepEqual 比较新旧值都是 [99, 2, 3]，判定为“相等”而不触发更新！
```
**解法**：遵循不可变更新（Copy-on-Write）原则，或提供自定义 `Equal: func(_, _ []int) bool { return false }`：
```go
list.Update(func(prev []int) []int {
    next := slices.Clone(prev)
    next[0] = 99
    return next
})
```

### Q2：为什么在 `Effect` 里调用 `s.Set(s.Get() + 1)` 报了死循环错误？
因为在 `rt.Effect` 中直接调用 `s.Get()` 会让该 `Effect` **订阅 `s`**，紧接着 `s.Set(...)` 又把该 `Effect` 自己标脏入队，导致无限自触发。
**解法**：用 `s.Update(func(v int) int { return v + 1 })`（`Update` 内部读取自身旧值是无追踪的），或者用 `rt.Untrack(s.Get)` 读取。

### Q3：没有配置 `SetScheduler` 时，后台协程调用了 `rt.ScheduleAsync(fn)` 什么时候会执行？
当未配置自定义调度器时，`rt.ScheduleAsync` 只会将任务安全放入该 `rt` 的信箱（不会在后台协程偷偷跑 `rt.Flush()`，因为那样会违反单协程契约！）。该信箱任务会在**所属主协程下一次主动调用 `rt.Flush()`**（或主协程下一次发生同步 `Signal.Set` / `rt.Batch` 结束触发刷新）时被消费执行。因此，凡是使用 `Resource` 或 `ScheduleAsync` 的程序，强烈建议配置 `RuntimeOptions.Scheduler` / `rt.SetScheduler` 并在主事件循环中驱动 `rt.Flush()`。

### Q4：WebAssembly（`GOOS=js GOARCH=wasm`）环境下如何接入浏览器事件循环？
可以通过 `RuntimeOptions.Scheduler` 或 `rt.SetScheduler` 将 `rt.Flush` 挂载到浏览器的 `queueMicrotask` 或 `requestAnimationFrame` 上：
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
这样同一事件回调或异步请求周期内的所有状态变更都会自动合并为一次微任务 DOM 更新。

### Q5：为什么强制要求创建 `*signals.Runtime` 而不提供包级默认全局函数？
包级可变响应式全局变量（如全局 `activeConsumer`、全局 `executingWatch`、全局 `Flush` 队列与全局协程守卫）会隐式将整个 Go 进程绑定在单一 Goroutine 上，一旦遇到 `t.Parallel()` 并发测试、多会话服务、SSR 并发请求或 Actor 模型就会发生竞态或互相污染。强制使用显式的 `rt := signals.NewRuntime()` 从架构根源上实现了**零全局可变状态与零锁跨实例并行**，同时借助 Go 1.27 结构体泛型方法保持了高度一致的 `rt.*` 调用体验。
