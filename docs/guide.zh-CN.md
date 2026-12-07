# `github.com/gradii/signals` 详细使用指南与架构手册

[English](./guide.md) | **简体中文** | [返回 README](../README.zh-CN.md)

`signals` 是一个面向 Go 1.27+ 的**零第三方依赖、纯单协程无锁、零稳态内存分配（`0 allocs/op`）**细粒度响应式状态库。其核心图算法与原语设计直接对齐 Angular Signals（包含 `Signal`、`Computed`、`LinkedSignal`、`Watch`/`Effect`、`DestroyRef`、`Untrack`、`Batch`/`Flush`/`SetScheduler`，以及面向 Go 并发后台任务的 `Resource` 与 `ScheduleAsync`）。

---

## 目录

1. [设计哲学与架构原理](#1-设计哲学与架构原理)
   - [为什么采用纯单协程无锁模型](#11-为什么采用纯单协程无锁模型)
   - [两阶段 Push-Pull（推-拉）无闪烁算法](#12-两阶段-push-pull推-拉无闪烁算法)
   - [Live 与 Non-Live 节点生命周期与自动 GC](#13-live-与-non-live-节点生命周期与自动-gc)
2. [核心响应式原语详解](#2-核心响应式原语详解)
   - [`Signal` 与 `ReadonlySignal`：可写基础状态](#21-signal-与-readonlysignal可写基础状态)
   - [相等性判定三层策略（`EqualFn`）](#22-相等性判定三层策略equalfn)
   - [`Computed`：惰性纯派生信号](#23-computed惰性纯派生信号)
   - [`LinkedSignal`：随上游自动重置的可写派生信号](#24-linkedsignal随上游自动重置的可写派生信号)
   - [`Effect`、`DestroyRef` 与底层 `CreateWatch`](#25-effectdestroyref-与底层-createwatch)
   - [`Untrack` 与 `UntrackDo`：无追踪读取](#26-untrack-与-untrackdo无追踪读取)
   - [`Batch`、`Flush` 与 `SetScheduler`：批量合并与帧调度](#27-batchflush-与-setscheduler批量合并与帧调度)
3. [并发模型与跨 Goroutine 编程规范](#3-并发模型与跨-goroutine-编程规范)
   - [单协程所有权契约与 API 协程安全速查表](#31-单协程所有权契约与-api-协程安全速查表)
   - [后台 Goroutine 如何安全读取状态](#32-后台-goroutine-如何安全读取状态)
   - [方式一：`ScheduleAsync` + `SetScheduler` + `Flush` 事件循环](#33-方式一scheduleasync--setscheduler--flush-事件循环)
   - [方式二：`Resource` 声明式并发异步加载器](#34-方式二resource-声明式并发异步加载器)
4. [调试期单协程所有权守卫（`-race` / `-tags=sigdebug`）](#4-调试期单协程所有权守卫-race---tagssigdebug)
5. [内存布局、零分配机制与性能基准](#5-内存布局零分配机制与性能基准)
6. [常见陷阱与 FAQ](#6-常见陷阱与-faq)

---

## 1. 设计哲学与架构原理

### 1.1 为什么采用纯单协程无锁模型

在 UI 渲染引擎、WebAssembly 前端应用、游戏主循环（60/120 FPS tick）以及 Actor 模型的单协程状态机中，99% 的高频状态派生与副作用都在**同一个主事件循环协程**上同步完成。若在每个响应式节点内部都塞入读写锁（`sync.RWMutex`）和每次调用的 Goroutine ID 查询：

- 单个 `Signal` 的内存体积会翻倍，破坏 CPU L1 Cache Line（64 字节）局部性；
- 高频读取 `Computed.Get()` 会付出不必要的同步指令开销；
- 多协程直接并发修改有向无环图（DAG）极易造成业务逻辑层面的竞态与中间不一致状态（Glitch）。

因此，`signals` 采用了**职责彻底分离**的架构：
- **响应式图本身 100% 单协程无锁**：所有节点读写、依赖追踪、版本号比对与 `Effect` 刷新均无任何锁和原子写开销。
- **跨协程 I/O 走显式边界**：整个包中**唯一的一把互斥锁**位于异步投递信箱（`ScheduleAsync` / `Resource` 完成回传），且平时由原子布尔标志 `hasInbox` 短路——没有跨协程投递时，`Flush()` 连这把锁都不会触碰。

### 1.2 两阶段 Push-Pull（推-拉）无闪烁算法

`signals` 通过 **Push（推脏标记）+ Pull（按需拉取版本号验证）** 解决经典的“菱形依赖闪烁（Diamond Glitch）”与“无效重算”问题：

```mermaid
flowchart LR
    A["Signal: count"] --> B["Computed: isEven (count % 2 == 0)"]
    A --> C["Computed: clamped"]
    B --> D["Computed / Effect: summary"]
    C --> D
```

1. **第一阶段：Push（同步推脏通知）**
   当调用 `count.Set(newVal)` 且新旧值不相等时：
   - `count.version++`，同时全局纪元 `graphEpoch++`。
   - 沿反向活跃订阅链表（`consumersHead`）向下游递归标记 `flagDirty`，并将受影响的活跃 `Watch` / `Effect` 推入待刷新队列。
   - **注意**：Push 阶段**绝不执行**任何 `Computed` 的计算函数（此阶段读取任何 Signal 都会直接 panic，从而在根源上杜绝通知期重入）。
2. **第二阶段：Pull（惰性按需拉取验证）**
   当用户代码调用 `summary.Get()`，或 `Flush()` 驱动 `Effect` 执行时：
   - **全局纪元短路**：对于未被 `Effect` 订阅的独立 `Computed`，若其 `lastCleanEpoch == graphEpoch`（自上次确认干净以来全图没有任何 Signal 发生过写入），直接以 ~3.6ns 返回缓存值，无需遍历上游依赖。
   - **逐级版本号轮询（Polling）**：若节点处于 `flagDirty`，它会按依赖顺序检查上游节点的 `version`。假如 `count` 从 `2` 变为 `4`，`isEven` 重算后仍为 `true`，则 `isEven` 的 `version` **不会递增**；若下游消费者仅依赖 `isEven`，轮询发现 `isEven.version` 未变，便直接清除 `flagDirty` 并跳过自身执行！

### 1.3 Live 与 Non-Live 节点生命周期与自动 GC

理解 `signals` 的内存管理只需记住一条规则：**只有活跃的副作用（`Effect` / `Watch` / `Resource`）才会在上游节点挂反向指针**。

| 类型 | 图角色 | 是否需要调用 `Destroy()`？ | GC 行为 |
| --- | --- | --- | --- |
| `Signal[T]` | 纯 Producer | 不需要 | 无外部引用且无下游 Live 消费者时自动由 Go GC 回收 |
| `Computed[T]` | Consumer + Producer | **不需要**（也无 `Destroy` 方法） | 未被 `Effect`/`Watch` 观察时属于 **Non-Live** 节点，上游 `Signal` **不持有**指向它的指针，脱离作用域立即被 GC |
| `LinkedSignal[T]` | Consumer + Writable Producer | **不需要** | 与 `Computed` 相同：无下游 Live 消费者时不挂反向边，自动被 GC |
| `EffectRef` / `Watch` | 始终为 **Live** Consumer | **需要**（`ref.Destroy()` 或绑定 `DestroyRef`） | 存活期间挂载在上游 `Signal` 的 `consumersHead` 上；调用 `Destroy()` 后立即断连所有边并可被 GC |
| `Resource[T]` | 内部含一个 Live `Effect` 与后台 `context.Context` | **需要**（`res.Destroy()` 或绑定 `DestroyRef`） | `Destroy()` 会取消正在运行的后台 Goroutine `ctx`、释放 `loader` 引用并断开内部 `Effect` |

---

## 2. 核心响应式原语详解

### 2.1 `Signal` 与 `ReadonlySignal`：可写基础状态

```go
// 创建基础可写 Signal（支持任意类型 T）
count := signals.NewSignal(0)

// 带可选配置创建
user := signals.NewSignal(User{ID: 1, Name: "Ada"}, signals.SignalOptions[User]{
    DebugName: "currentUser",
    Equal: func(a, b User) bool {
        return a.ID == b.ID && a.Name == b.Name
    },
})

// 读取值（若当前处于 Computed / LinkedSignal / Effect 执行栈中，自动建立依赖）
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

1. **自定义 `EqualFn[T]`（最高优先级）**：若 `Options.Equal != nil`，在无追踪（Untracked）模式下调用 `Equal(oldVal, newVal)`。
2. **严格可比较类型零分配快路径（默认快路径）**：在节点创建时通过 `reflect.TypeFor[T]()` 一次性静态判定 `T` 是否为严格可比较类型（布尔、数值、字符串、指针、Channel，或全部字段均严格可比较的 `struct` / `array`）。若是，打上 `flagComparable` 标志，运行时直接走栈上 `any(a) == any(b)`（**0 反射、0 堆分配**，并对 `float32`/`float64` 及自定义浮点别名类型按 Angular `Object.is` 语义将 `NaN == NaN` 视为相等；包含 `interface{}` 字段的结构体会自动排除在快路径之外以避免运行时不可比较动态载荷 panic）。
3. **动态/不可比较类型安全回退**：对于 `slice`、`map`、`func` 或含 `any` 接口字段的复合类型，若未提供自定义 `Equal`，自动回退到安全的类型检查 + `reflect.DeepEqual(a, b)`，绝不会因 `==` 触发运行时 panic。

> **性能建议**：如果 `Signal` 存放的是 `[]T` 或 `map[K]V` 且处于高频更新路径，推荐显式传入自定义 `Equal`（如 `slices.Equal`，或者当你希望每次 `Set` 都强制通知下游时传入 `func(a, b []T) bool { return false }`），从而避开 `reflect.DeepEqual`。

### 2.3 `Computed`：惰性纯派生信号

`Computed[T]` 是**严格只读、惰性求值且带记忆化缓存**的派生信号：

```go
price := signals.NewSignal(100)
qty := signals.NewSignal(2)

total := signals.NewComputed(func() int {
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
- **严格的纯函数禁写约束**：在 `Computed`（及 `LinkedSignal` 派生函数）的求值调用栈内，**绝对禁止向任何 `Signal` / `LinkedSignal` 写入数据或创建 `Resource`**——即便你在里面套了一层 `Untrack` 或 `UntrackDo`，依然会触发 `"signals: cannot write to signals within a computed derivation"` panic。
- **环检测**：若 `A -> B -> A` 形成循环依赖，`Get()` 会立即 panic `"signals: Detected cycle in computations."`。

### 2.4 `LinkedSignal`：随上游自动重置的可写派生信号

在很多业务场景中，某个状态**平时默认跟随上游数据变化，但在两次上游变化之间允许用户手动临时修改**（例如：切换商品列表时默认选中第一项，用户可手动点选第三项，当商品列表刷新时自动重置或按规则保留已选项）。`LinkedSignal` 正是为此设计的原语。

#### 模式 A：简写模式 `NewLinkedSignal`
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
activeItem.Set("C")           // 手动覆盖
fmt.Println(activeItem.Get()) // "C"

items.Set([]string{"X", "Y"}) // 上游 items 改变 -> 自动重置！
fmt.Println(activeItem.Get()) // "X"
```

#### 模式 B：历史感知模式 `NewLinkedSignalWithPrev`
当重置逻辑需要参考**上一次的源数据与上一次的派生值**时使用：

```go
pageOptions := signals.NewSignal([]int{10, 20, 50})

pageSize := signals.NewLinkedSignalWithPrev(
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
celsius := signals.NewSignal(0.0)
fahrenheit := signals.NewLinkedSignal(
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

### 2.5 `Effect`、`DestroyRef` 与底层 `CreateWatch`

#### `Effect` 与清理回调 `OnCleanup`
`Effect` 创建后会**在隐式 `Batch` 中立即同步执行第一次**以收集初始依赖，之后每当依赖的信号发生实质变化时重新执行：

```go
destroyRef := signals.NewDestroyRef()
defer destroyRef.Destroy() // LIFO 逆序销毁所有绑定的 Effect 与 Resource

query := signals.NewSignal("golang")

ref := signals.Effect(func() {
    q := query.Get()
    timer := time.NewTimer(300 * time.Millisecond)

    // OnCleanup 会在下一次该 Effect 重跑前，或调用 Destroy() 时无追踪地执行一次
    signals.OnCleanup(func() {
        timer.Stop()
    })
}, signals.EffectOptions{
    DestroyRef: destroyRef,
    DebugName:  "searchDebounceEffect",
})
_ = ref // 也可随时单独调用 ref.Destroy()
```

**`Effect` 与 `DestroyRef` 的可靠性保障：**
- `Effect` 内部**允许**写入其他 `Signal`（`flagAllowWrites`）。首次同步执行包裹在 `Batch` 中，因此自触发的写入会在首次依赖收集完整结束后按 FIFO 波次干净收敛。
- `signals.OnCleanup(fn)` 自动绑定到当前同步执行的 `Effect` / `Watch`（支持在可组合 helper 函数与 `UntrackDo` 内部直接调用；在同步执行期外、通知阶段、`Computed`/`LinkedSignal` 派生栈内或清理函数自身内部调用均会直接 panic）。单次注册保持 **0 额外堆分配**；同一轮内若多次调用 `OnCleanup(...)`，所有已注册的清理函数会按顺序链式执行（即使前一个清理函数 panic，后续清理函数依然由 `defer` 保障运行）；若下一次重跑没有再次注册，旧清理函数不会重复触发。
- 若 `Effect` 在构造期的首次同步执行就发生 panic，运行时会自动将其从已读取的 `Signal` 上解绑销毁，绝不留下无法被调用方清理的“幽灵订阅”。
- `DestroyRef.Destroy()` 具备**异常隔离**：即使其中某个销毁回调发生 panic，排在后面的其余 `Effect` 断连与 `Resource` Context 取消回调依然会全部执行完毕，最后再重抛第一个捕获到的 panic。

#### 底层框架原语 `CreateWatch`
如果你正在基于 `signals` 构建自己的 UI 组件渲染器（例如让每个组件视图拥有独立的脏渲染队列，而不是走全局 `Effect` 队列），可直接使用底层 `CreateWatch`：

```go
w := signals.CreateWatch(
    func() {
        renderComponentView()
    },
    func(dirtyWatch *signals.Watch) {
        // 注意：此回调在 Push 通知阶段执行！
        // 严禁在此处同步读取 Signal 或同步调用 dirtyWatch.Run()，只能将其入队（或对已卸载视图调用 dirtyWatch.Destroy()）！
        renderQueue = append(renderQueue, dirtyWatch)
    },
    false, // allowSignalWrites：渲染函数通常设为 false 禁止渲染期改状态
)
defer w.Destroy()

w.Run() // CreateWatch 默认不自动执行首次运行，需显式调用 w.Run() 或 w.Notify() 启动追踪
```

### 2.6 `Untrack` 与 `UntrackDo`：无追踪读取

当你在 `Computed` 或 `Effect` 中只想读取某个 `Signal` 的当前快照值，但**不希望该 `Signal` 变化时触发当前消费者重跑**，使用 `Untrack`（有返回值）或 `UntrackDo`（无返回值）：

```go
// 1. 有返回值：直接传入 .Get 方法引用最简洁
msg := signals.NewComputed(func() string {
    // 只有 activeTab 改变才重算；loggerLevel 改变不会触发重算
    return fmt.Sprintf("[%s] tab=%s", signals.Untrack(loggerLevel.Get), activeTab.Get())
})

// 2. 无返回值代码块（常用于 Effect 内读取辅助状态并写入另一 Signal）
signals.Effect(func() {
    ev := incomingEvent.Get()
    signals.UntrackDo(func() {
        eventCount.Set(eventCount.Get() + 1) // 读取 eventCount.Get() 不会被外层 Effect 追踪，避免自循环！
    })
    _ = ev
})
```

> **架构设计说明 —— 为什么 `Untrack` 与内部钩子隔离（`pauseReactiveContext`）不同？**
> - `Untrack` / `UntrackDo` **只关闭“信号依赖追踪”**（`activeConsumer = nil`），**刻意保留当前正在运行的 `Effect` / `Watch` 作用域**（`executingWatch`），从而保证在 `Effect` 的 `UntrackDo` 块内部调用 `signals.OnCleanup(fn)` 依然能正常注册到外层 `Effect`。
> - Angular 采用局部传参 `effect((onCleanup) => ...)`，外部比较器（如 `equal`）从词法作用域上拿不到 `onCleanup`，因此单靠 `untracked(...)` 就够了；而本库提供的是包级函数 `signals.OnCleanup(fn)`，因此节点级配置与运行时回调（`EqualFn`、`LinkedSignalOptions.Set`、`DestroyRef` 销毁、清理函数执行、`SetScheduler` 回调、`ScheduleAsync` 信箱消费）内部统一使用 `pauseReactiveContext()` **同时关闭信号追踪与 `OnCleanup` 作用域**——防止比较器或钩子中误调 `OnCleanup` 时偷偷挂到调用方 `Effect` 上，而是立即触发 panic。

### 2.7 `Batch`、`Flush` 与 `SetScheduler`：批量合并与帧调度

#### 默认模式（同步自动刷新）
当未设置自定义调度器（`SetScheduler(nil)`，默认状态）且不在 `Batch` 内时，每次 `Signal.Set` 改变值后都会立即在返回前自动执行 `Flush()`，因此紧接着读取任何 `Effect` 产生的副作用结果都是立即可见的。

若要一次性修改多个关联 `Signal` 而只让下游 `Effect` 刷新一次，使用 `Batch`（支持任意层嵌套，仅在最外层 `Batch` 退出时统一触发一次刷新）：

```go
signals.Batch(func() {
    x.Set(10)
    y.Set(20)
    z.Set(30)
}) // 此处所有脏 Effect 与期间到达的异步信箱仅合并执行 1 轮！
```

#### 帧循环 / 事件循环接管模式（`SetScheduler` + `Flush`）
在真实 GUI、TUI（如 BubbleTea）、WebAssembly 或游戏引擎中，你通常希望同一帧内的所有 Signal 写入与后台任务回调全部合并到帧末统一执行一次 `Flush()`：

```go
// onSchedule 在每个待刷新周期只会触发【一次】（单次 CAS 合并），直到 Flush() 被调用后才重新武装；
// 若在调用 SetScheduler 之前信箱或队列中已有待处理任务，SetScheduler 会立即触发一次唤醒。
wakeCh := make(chan struct{}, 1)
prev := signals.SetScheduler(func(flush func()) {
    select {
    case wakeCh <- struct{}{}:
    default:
    }
})
defer signals.SetScheduler(prev)

// 在主协程事件循环中：
for {
    select {
    case <-wakeCh:
        signals.Flush() // 先排空所有后台 ScheduleAsync/Resource 投递，再按 FIFO 波次跑完所有脏 Effect
    case <-quitCh:
        return
    }
}
```

> **Panic 无损恢复与自动重唤醒保证**：如果在 `Flush()` 过程中排在第 1 个的 `Effect` 或 `ScheduleAsync` 回调发生了 panic 并被主循环 `recover()` 捕获，同批次排在第 2、第 3 个尚未执行的 `Effect` 和后台投递**绝不会丢失或卡死**——它们会按原 FIFO 顺序完整归还至队列头部，且若配置了 `SetScheduler` 会自动补发下一帧唤醒通知。若存在死循环互写，`Flush()` 超过 `100,000` 轮迭代后会自动抛出 `"signals: possible infinite effect update loop detected"`。

---

## 3. 并发模型与跨 Goroutine 编程规范

### 3.1 单协程所有权契约与 API 协程安全速查表

整个响应式图归属于创建和驱动它的**唯一所属 Goroutine（Owning Goroutine）**。请严格遵守下表边界：

| 操作 / API | 所属主 Goroutine | 其他后台 Goroutine（含 `Resource` 的 `loader`） |
| --- | :---: | :---: |
| `NewSignal` / `Get` / `Set` / `Update` / `AsReadonly` | ✅ 安全 | ❌ **严禁直接调用**（存在无锁数据竞争） |
| `NewComputed` / `Get` | ✅ 安全 | ❌ **严禁直接调用**（`Get` 会修改链表与缓存状态） |
| `NewLinkedSignal*` / `Get` / `Set` / `Update` | ✅ 安全 | ❌ **严禁直接调用** |
| `Effect` / `CreateWatch` / `DestroyRef` / `Batch` | ✅ 安全 | ❌ **严禁直接调用** |
| `Flush()` / `SetScheduler(...)` | ✅ 安全 | ❌ **严禁直接调用**（`Flush` 必须在所属主协程执行） |
| **`ScheduleAsync(fn func())`** | ✅ 安全 | ✅ **任意 Goroutine 并发安全！（唯一跨协程写回通道）** |
| `NewResource` 的 `params` 函数 | ✅ 在主协程同步执行 | — |
| `NewResource` 的 `loader(ctx, req)` 函数 | — | ✅ 在独立后台 Goroutine 并发执行（内部严禁直接读写 Signal） |

### 3.2 后台 Goroutine 如何安全读取状态

后台 Goroutine **不能**直接持有 `*Signal[T]` 并调用 `s.Get()`（即使只读也不安全，因为主协程可能正在写入多字长结构体或修改图状态）。正确做法始终是**在主协程读取出普通 Go 值（快照），再将普通值传给后台 Goroutine**：

```go
// ✅ 正确：在主协程先调用 .Get() 取出纯值快照（注意切片/Map 若后台只读应使用不可变替换模式更新 Signal）
endpoint := apiEndpointSig.Get()
timeout := timeoutSig.Get()

go func(url string, d time.Duration) {
    res, err := doHTTPRequest(url, d)
    signals.ScheduleAsync(func() {
        // 回到主协程 Flush() 时再安全写入 Signal！
        if err != nil {
            errSig.Set(err)
            return
        }
        dataSig.Set(res)
    })
}(endpoint, timeout)
```

### 3.3 方式一：`ScheduleAsync` + `SetScheduler` + `Flush` 事件循环

`ScheduleAsync(fn)` 是连接任意后台 Goroutine（网络收包协程、定时器、`fsnotify` 文件监听、WebSocket 读循环等）与响应式主协程的通用桥梁：

1. 后台协程调用 `signals.ScheduleAsync(func() { ... })`：将闭包压入双缓冲 `inboxActive` 切片，将原子标志 `hasInbox` 置为 `true`。
2. 若主协程已通过 `SetScheduler` 注册了唤醒钩子，`ScheduleAsync` 会自动触发唤醒回调（多个后台协程并发投递只会合并触发一次唤醒通知）。
3. 主协程收到唤醒信号后调用 `signals.Flush()`：一次性无锁交换出整批信箱回调在主协程上顺序执行，紧接着在同一帧内将由此引发的所有脏 `Effect` 刷新至静止（Quiescent）。

### 3.4 方式二：`Resource` 声明式并发异步加载器

对于“响应式参数变化 -> 自动取消上一个未完成请求 -> 在后台 Goroutine 发起新请求 -> 结果自动投递回主协程响应式状态”这一最常见的异步数据流，`NewResource` 与 `NewResourceWithOpt` 提供了开箱即用的完整封装。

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

#### 基础用法 `NewResource` 与带启停控制的 `NewResourceWithOpt`

```go
destroyRef := signals.NewDestroyRef()
defer destroyRef.Destroy()

keyword := signals.NewSignal("")

// 使用 NewResourceWithOpt 支持在空关键字时停留在 ResourceIdle 状态不发请求
searchRes := signals.NewResourceWithOpt(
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

#### 在主协程消费 `Resource` 的两种风格

1. **Go 惯用风格 `Get() (T, error)`（永不因业务错误 panic，推荐）**：
   ```go
   items, err := searchRes.Get() // 同时建立响应式依赖；Error 态返回 (DefaultValue, err)
   ```
2. **Angular 对齐风格 `HasValue()` / `Error()` / `Value()`**：
   - `searchRes.Status()`：返回 `ResourceStatus`（`Idle` / `Loading` / `Reloading` / `Resolved` / `Error` / `Local`）
   - `searchRes.IsLoading()`：`Loading` 或 `Reloading` 时为 `true`
   - `searchRes.HasValue()`：持有有效 `Resolved` 或 `Local` 值时为 `true`（`Error` 态为 `false`）
   - `searchRes.Value()`：正常时返回值（未就绪返回 `DefaultValue`）；**注意：当处于 `ResourceError` 状态时调用 `Value()` 会 panic `*signals.ResourceValueError`（可通过 `errors.Is` / `errors.As` 解包原始 `Err`）**。
   - *内存优化特性*：`Value`、`Status`、`IsLoading`、`Error`、`HasValue` 五个派生 `Computed` 均采用**首次调用按需懒创建**，仅使用 `Get()` 的场景不会分配多余节点。

#### 手动重载 `Reload()` 与本地乐观更新 `Set()` / `Update()`
- `ok := searchRes.Reload()`：在不改变参数的前提下重新触发后台 `loader`，状态进入 `ResourceReloading`，**加载期间继续保留上一次成功的值（`HasValue() == true`）**；若重载得到的新结果与旧值相等（按 `ResourceOptions.Equal` 判定），仅依赖 `Value()` 的下游 `Effect` 甚至不会重复触发！若当前处于 `Idle`、`Loading`、`Reloading` 或因 `params()` 自身 panic 而无有效参数时，`Reload()` 返回 `false`。
- `searchRes.Set(localItems)` / `searchRes.Update(fn)`：立即取消任何在途后台请求，将状态切换为 `ResourceLocal` 并应用本地值（直至下次上游 `params` 变化时重新发起后台加载）。

---

## 4. 调试期单协程所有权守卫（`-race` / `-tags=sigdebug`）

为了帮助在开发与测试阶段第一时间揪出违规跨 Goroutine 直接读写 Signal 的隐患，`signals` 内置了编译标签条件守卫：

- **生产默认编译（无标签）**：`BindGoroutine()` 与所有内部校验函数均编译为空函数并被编译器完全内联消除（**`0 ns`、`0 B` 开销**）。
- **开启 `-race`（如 `go test -race`）或 `-tags=sigdebug`（如 `go run -tags=sigdebug .`）**：自动激活运行时协程所有权校验！

### 最佳实践：在主循环启动处调用 `signals.BindGoroutine()`

```go
func main() {
    // 将当前主循环 Goroutine 绑定为响应式图的唯一合法拥有者
    signals.BindGoroutine()
    defer signals.UnbindGoroutine()

    runMainEventLoop()
}
```

激活后，以下两类违规操作会立即抛出结构化的 `*signals.CrossGoroutineError`（支持 `errors.As`）：
1. **任何后台 Goroutine 直接调用 `Get`、`Set`、`Update`、`Effect`、`Flush` 等 API**（即使主协程当时恰好处于空闲休眠状态，只要绑定了 `BindGoroutine()` 也会 100% 拦截）：
   `signals: illegal cross-goroutine reactive access Signal.Set ("counter") from goroutine 34 (owned by goroutine 1); use Resource or ScheduleAsync`
2. **在 `Resource` 的后台 `loader` 函数中直接读写任何 Signal**（无需调用 `BindGoroutine()` 也会在 `-race` / `sigdebug` 下自动 100% 拦截）：
   `signals: illegal reactive access Signal.Get ("token") inside Resource background loader (goroutine 21); read reactive dependencies in Resource params and deliver updates via return value or ScheduleAsync`

---

## 5. 内存布局、零分配机制与性能基准

### 64 位平台核心结构体内存尺寸

| 结构体 | 精确大小（64-bit） | 创建时堆分配次数 | 设计要点 |
| --- | :---: | :---: | --- |
| `producerNode` | **48 B** | — | 紧凑位标志 `uint16` + 状态 `uint8` + 内联计数 `uint8` |
| `dependencyLink` | **48 B** | 0（≤2 依赖时内联） | 双向订阅边与前向依赖边复用同一节点 |
| `Signal[int]` | **64 B** | **1 alloc** | 恰好装入 **1 条 64 字节 CPU Cache Line** |
| `consumerNode` | **192 B** | — | `producerNode` 强制偏移 0 嵌入 + 内联 2 槽 `dependencyLink` 池 + 回收自由链表 |
| `Computed[int]` | **232 B** | **1 alloc** | 惰性求值，无下游 Live 观察者时零反向指针 |
| `EffectRef` | **216 B** | **1 alloc** | 内联 `Watch`，无需额外 `Owner` 包装分配 |
| `DestroyRef` | **32 B** | **1 alloc** | 轻量切片收集器 |
| `ReadonlySignal[T]` / `ReadonlyResource[T]` | **16 B（值类型）** | **0 allocs** | `AsReadonly()` 直接按值返回栈上接口视图 |

### Apple M2（`darwin/arm64`，Go 1.27）实测基准

| Benchmark | 耗时 | 内存分配 | 分配次数 |
| --- | :---: | :---: | :---: |
| `BenchmarkCleanComputedGet`（干净派生信号读取） | **3.65 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkSignalSetAndComputedGet`（写入 + 重算读取） | **30.72 ns/op** | **0 B/op** | **0 allocs/op** |
| `BenchmarkZeroAllocVec3Pipeline`（`Vec3` 结构体 `Signal -> Computed -> Effect` 全链路更新） | **77.60 ns/op** | **0 B/op** | **0 allocs/op** |

### 编写零分配（`0 allocs/op`）响应式热路径的技巧

1. **优先使用值类型结构体（如 `Vec3`、`Rect`、定长数组）**：≤2 个上游依赖的 `Computed` 和 `Effect` 直接复用 `consumerNode` 内联的 `inlineLinks [2]dependencyLink`，连边节点都不会发生堆分配；超过 2 个依赖的节点在动态切换分支时也会通过节点自带的 `freeLinks` 空闲链表循环复用已分配的 `dependencyLink`。
2. **双缓冲队列预热后零分配**：`Flush()` 的 `effectActive` / `effectSpare` 以及 `ScheduleAsync` 的 `inboxActive` / `inboxSpare` 均采用双缓冲底层数组交换（回收前自动 `clear` 消除悬挂指针防止内存泄漏），首轮扩容后稳态刷新永远 `0 allocs/op`。
3. **非可比较类型显式提供 `EqualFn[T]`**：对于切片或含动态接口的结构体，提供强类型 `Equal: func(a, b MySliceState) bool { ... }` 可彻底消除 `defaultFallbackEqual` 中的 `interface{}` 装箱逃逸。

---

## 6. 常见陷阱与 FAQ

### Q1：就地修改 `Signal` 内部的切片或指针字段为什么没有触发 `Effect`？
```go
list := signals.NewSignal([]int{1, 2, 3})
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
因为在 `Effect` 中直接调用 `s.Get()` 会让该 `Effect` **订阅 `s`**，紧接着 `s.Set(...)` 又把该 `Effect` 自己标脏入队，导致无限自触发。
**解法**：用 `s.Update(func(v int) int { return v + 1 })`（`Update` 内部读取旧值是无追踪的），或者用 `signals.Untrack(s.Get)` 读取。

### Q3：没有调用 `SetScheduler` 时，后台协程调用了 `ScheduleAsync(fn)` 什么时候会执行？
当未配置 `SetScheduler` 时，`ScheduleAsync` 只会将任务安全放入信箱（不会在后台协程偷偷跑 `Flush()`，因为那样会违反单协程契约！）。该信箱任务会在**所属主协程下一次主动调用 `signals.Flush()`**（或主协程下一次发生同步 `Signal.Set` / `Batch` 结束触发刷新）时被消费执行。因此，凡是使用 `Resource` 或 `ScheduleAsync` 的程序，强烈建议配置 `SetScheduler` 并在主事件循环中驱动 `signals.Flush()`。

### Q4：WebAssembly（`GOOS=js GOARCH=wasm`）环境下如何接入浏览器事件循环？
可以通过 `SetScheduler` 将 `Flush` 挂载到浏览器的 `queueMicrotask` 或 `requestAnimationFrame` 上：
```go
flushJS := js.FuncOf(func(_ js.Value, _ []js.Value) any {
    signals.Flush()
    return nil
})
signals.SetScheduler(func(_ func()) {
    js.Global().Call("queueMicrotask", flushJS)
})
```
这样同一事件回调或异步请求周期内的所有状态变更都会自动合并为一次微任务 DOM 更新。
