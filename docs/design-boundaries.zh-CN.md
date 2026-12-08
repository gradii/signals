# `signals` 架构边界与防膨胀设计宪章（Production vs. Debug 契约）

**简体中文** | [English](./design-boundaries.md) | [返回架构手册](./guide.zh-CN.md)

本文档定义 `github.com/gradii/signals` 的**复杂度边界与防御分层准则**。其核心目的有二：
1. 保持生产态内核像 Angular Signals 上游源码一样**极简、直接、热路径零 `defer` 回滚开销**；
2. **作为未来演进与 Code Review（含 AI 深度审查）的硬性准绳**：明确哪些极端“违规误用后 `recover()` 继续运行”的场景属于**契约外反模式**——它们在正常代码中极难出现，且在 `-race` / `-tags=sigdebug` 调试模式下会 **100% 当场报错拦截**，因此**严禁为了给这类违规调用做“事务级状态回滚”而在生产代码中叠加标志位与恢复补丁**。

---

## 一、三层防御架构准则

`signals` 严格借鉴 Angular `ngDevMode` 与 Rust `debug_assert!` 的分层思想，将运行时保障划分为三层：

| 层级 | 编译范围 | 职责范围 | 性能与代码复杂度预算 |
| --- | --- | --- | --- |
| **L1：生产核心源码**<br>*(Pure Prod Modules: 11 个 `<module>.go` + `prod_test.go`, `!race && !sigdebug`)* | 默认生产构建 | **1:1 对齐 Angular `ngDevMode = false`** 的纯净生产模块（`api`/`runtime`/`equality`/`graph`/`signal`/`computed`/`linked_signal`/`untracked`/`watch`/`effect`/`resource`）：正统 Push-Pull 图算法、惰性求值、业务错误记忆化、核心通知期禁读写与 `Flush` 死循环保护 | **源码零 Debug 桩调用、零空 `defer`、零冗余参数/跨实例防御、`Runtime` 零调试字段**，热路径 **`0 allocs/op`** |
| **L2：独立 Debug 替代源码**<br>*(Dedicated Debug Modules: 11 个 `<module>_debug.go` + `*_debug_test.go`, `race \|\| sigdebug`)* | `-race` 或 `-tags=sigdebug`<br>*(单测与 CI 默认必跑)* | **写满防御的 11 个完整替代实现文件**：`nil` 接收者/零值结构体/空回调/跨 `Runtime` 校验、全链路跨协程与 `Resource` `loader` 拦截、`Resource` `params` 违规重抛（对齐 Angular `isInParamsFunction` + `rethrowFatalErrors`）、`Computed+Untrack` 禁写与禁副作用、`LinkedSignalOptions.Set` `rawSet` 逃逸拦截、`EqualFn`/`String()`/`Scheduler`/`DestroyRef` 钩子域与只读副作用全封锁、通知期全生命周期拦截 | 物理隔离于 11 个 `*_debug.go` 中，防御彻底不妥协；生产编译完全不参与编译（**`0 ns`、`0 B`、`0 AST 节点`**） |
| **L3：明确拒绝的反模式**<br>*(Non-Goals / No Rollback)* | **不予支持** | **对违反 L2 契约的致命 panic 进行 `recover()` 后，要求同一个 `Runtime` 自动做事务级脏标志回滚** | **0 行生产代码**（严禁为此类场景增加恢复函数或特殊标志位） |

---

## 二、为什么绝不为“违规 Panic”编写事务级回滚？（防补丁膨胀清单）

在过往的对抗式 Code Review 中，很容易推演出形如*“假如用户在钩子 X 里违规做了 Y 触发了 panic，然后外层用 `recover()` 吞掉这个 panic 并继续复用同一个 `Runtime`，某节点的 `flagDirty` 会不会残留？”*的边缘假设。

如果把所有此类假设都当成生产代码必须兜底的“事务”，会导致每个节点通知都要挂 `defer`、状态标志位翻三倍、代码量膨胀一倍。以下 **6 类边缘场景** 被正式界定为**由 Debug 模式拦截、生产态不做事务回滚**（或按正统 DAG 契约处理）：

### 1. 在 `EqualFn`、`String()`、`SetScheduler`、`DestroyRef`、`drainInbox` 回调里调用 `rt.OnCleanup`
- **为什么极难触发**：比较器 `Equal(a, b)` 与字符串格式化 `String()` 是纯值函数；正常业务代码没有任何理由在判断两个值是否相等时注册 `Effect` 清理器。
- **为什么过不了 Debug 模式**：生产态与 Angular `untracked()` 完全一致，仅切换 `activeConsumer = nil`；而在 `-race` / `-tags=sigdebug` 下，进入上述内部钩子会标记 `debugHookScope`，一旦内部误调 `rt.OnCleanup`，立即精确 panic：
  `signals: illegal OnCleanup call inside EqualFn`。
- **防膨胀规则**：生产态无需在 10+ 处维护 `pauseReactiveContext()` 双重上下文保存/恢复（仅 `Watch` 自身执行清理函数 `runCleanupUntracked` 时清空 `executingWatch` 即可）。

### 2. 在 `Computed` / `LinkedSignal` 派生函数内部套一层 `rt.Untrack` 强行写信号或调 `Flush` / `Effect` / `Destroy`
- **为什么极难触发**：派生计算是纯函数。直接在 `Computed` 里写信号在生产态已被 `activeConsumer`（无 `allowWrites` 权限）单条判断直接拦住；只有刻意套一层 `rt.Untrack(func() { sig.Set(1) })` 试图绕过追踪并产生副作用才会触及此边界（且 Angular 原版甚至允许 `untracked` 内写信号）。
- **为什么过不了 Debug 模式**：`computed_debug.go` 与 `linked_signal_debug.go` 维护 `debug.computedDepth` 计数器（配合 `graph_debug.go` / `watch_debug.go` / `effect_debug.go` / `resource_debug.go`），在 `go test -race` 或 `-tags=sigdebug` 下，即使套了 `Untrack` 也会 100% 触发 panic。
- **防膨胀规则**：生产态 `Runtime` 不保留 `inComputedDepth` 字段，不在每次 `Computed`/`LinkedSignal` 重算时执行 `defer inComputedDepth--`，也不在 15 个 API 入口重复手写 `if rt.inComputedDepth > 0`。

### 3. 捕获跨协程违规 `*CrossGoroutineError` 后继续复用该 `Runtime`
- **为什么极难触发**：`*CrossGoroutineError` 只在 `-race` / `-tags=sigdebug` 编译下存在，且仅当程序违反了“单 `Runtime` 单协程所有权”铁律（如在后台协程直接 `Get`/`Set`）时才会抛出。
- **为什么过不了 Debug 模式**：它本身就是 Debug / Race 模式下抓获并发数据竞争的致命断言，一旦触发说明测试已失败、存在 Data Race。
- **防膨胀规则**：严禁在 `computed.go`、`linked_signal.go`、`graph.go` 中编写 `if _, ok := rec.(*CrossGoroutineError)` 特判分支去回滚节点状态或降级 `flagMustPoll`。

### 4. 自定义 `CreateWatch` 的 `schedule` 钩子发生 panic（或在通知期销毁兄弟节点）后 `recover()` 继续运行
- **为什么极难触发**：`rt.Effect` 使用内置静态 `enqueueDefaultEffect`（仅切片 `append`，绝不可能 panic）。`rt.CreateWatch` 是供 UI 框架作者对接自定义脏队列的底层原语，其 `schedule(w)` 钩子的唯一合法职责是将 `w` 推入队列（如 `queue = append(queue, w)`）。
- **为什么过不了 Debug 模式**：在 Push 通知阶段（`inNotificationPhase == true`）读写任何信号、调用 `Run`/`Flush`/`Batch`/`OnCleanup`/`Destroy` 均直接 panic；Debug 模式下对 `schedule` 执行期做严格契约保护，任何违规在单测阶段即刻暴露。
- **防膨胀规则**：**严禁**为了“万一 `schedule` 钩子 panic 且被外层 `recover()`”而在 `producerNotifyConsumers` 与 `consumerMarkDirty` 热路径上挂载逐节点 `defer`、`consumerMarkDirtyRecover`、`nextNotifyConsumerLink` 或 `flagMustPoll` / `flagDefaultEffect`。保持 `producerNotifyConsumers` 为与 Angular 一致的 15 行无 `defer` 纯循环。

### 5. 循环依赖图（`A -> B -> A`）被 `recover()` 吞掉后要求动态自愈或手动覆盖
- **为什么极难触发**：响应式状态图必须是有向无环图（DAG）。`A -> B -> A` 属于代码逻辑写出死循环的静态/拓扑 Bug，对齐 Angular 语义直接抛出 `"signals: Detected cycle in computations."`。若强行把回边连入图会导致 `producerAddLiveConsumer` / `producerNotifyConsumers` 无限递归栈溢出。
- **为什么过不了测试**：环路在第一次求值时即直接 panic 暴露。
- **防膨胀规则**：完全对齐 Angular `computed.ts`，依赖 `state == stateComputing` 检测环路并按普通 `stateErrored` 记忆化，**不引入**字符串匹配 `cyclePanicMsg`、`flagCycleErrored` 或 `wasCycleErrored`。

### 6. 在创建 `Effect` / `Resource` 或执行 `DestroyRef.Destroy()` 期间，另一个无关 `Effect` 恰好在退出刷新时 panic
- **为什么区分业务错误与致命 panic**：
  - **受支持的正常业务异常（Domain Error）**：`Computed` / `LinkedSignal` 派生函数内的业务 panic（缓存进 `stateErrored`，上游变化后自动重算恢复），以及 `Resource` 的 `params` / `loader` 错误（转为 `ResourceError` 状态，可通过 `Get() (T, error)` 安全读取）。
  - **不受事务保护的副作用崩溃**：`Effect` 是终端副作用函数（无返回值），一旦 `Effect` 回调未自行处理错误而直接向外 panic，仅保证 `Flush` / `DestroyRef` 队列自身不丢剩余任务、不卡死锁状态，不要求正在嵌套构造中的外层调用链做复杂的多重嵌套 `Batch` + 双 `defer` 事务补偿。

---

## 三、Code Review 检查清单（提交补丁前必看）

在向 `signals` 提出防御性修改或采纳 Review 建议前，请先核对以下 3 个问题：

1. **这是正常业务数据流（如分支切换、菱形依赖、异步取消、GC 释放），还是违反 API 契约的非法调用？**
   - 正常数据流 Bug（如依赖去重、内存释放）👉 **必须在 L1 生产核心用最简数据结构解决**（例如用单份状态替代多份 `Computed` 缓存，而不是写 `recover()` 去清多份缓存）。
   - 违反 API 契约的非法调用 👉 **一律写进对应模块的独立替代源码 `<module>_debug.go`（`//go:build race || sigdebug`，如 `graph_debug.go`、`signal_debug.go`、`computed_debug.go`、`linked_signal_debug.go`、`watch_debug.go`、`effect_debug.go`、`resource_debug.go`）直接强报错，绝不在无后缀生产源码 `<module>.go` 中塞入空桩调用或 `defer`**（避免污染生产源码可读性与 Go 编译器 AST 内联预算）。
2. **这个改动是否在 `Signal.Get`、`Signal.Set`、`Computed.Get`、`consumerMarkDirty` 热路径上引入了新的 `defer` 或额外标志位？**
   - 若只是为了在某种契约违规 panic 被 `recover()` 后“保持图还能接着用”，**一律拒绝**。
3. **Angular 上游（`packages/core/primitives/signals`）是否需要这个机制？**
   - 若 Angular 上游不需要，且它也不是 Go 并发/静态类型（`*Runtime`、`ScheduleAsync`、`context.Context`、`valueState`）所必需的，优先反思是否偏离了最简模型。
