# signals

[English](./README.md) | **简体中文**

面向 Go 1.27+ 的**零第三方依赖、零稳态分配（`0 allocs/op`）、显式 `*Runtime` 实例隔离、单协程无锁** Push-Pull 细粒度响应式信号库（无任何可变包级全局变量；架构与原语设计对齐 Angular Signals 的响应式图、`LinkedSignal`、`Watch`/`Effect` 以及并发异步 `Resource`）。

📖 **文档导航**：
- **[🤖 AI 编程助手与第三方接入速查 (`llms.txt`)](./llms.txt)** — **供 AI Agent（Claude Code / Cursor / Copilot / Antigravity / Context7）读取的集成规范、`-tags=sigdebug` 必开调试指令与报错速查表**
- **[详细中文使用指南与架构手册 (`docs/guide.zh-CN.md`)](./docs/guide.zh-CN.md)** — 完整的架构原理、API 详解、并发规范、内存布局与 FAQ
- **[架构边界与防膨胀设计宪章 (`docs/design-boundaries.zh-CN.md`)](./docs/design-boundaries.zh-CN.md)** — 对齐 Angular 模块的 11 组 `<module>.go` vs. `<module>_debug.go` 三层防御契约与 Code Review 准则
- **[English Developer Guide & Architecture Manual (`docs/guide.md`)](./docs/guide.md)** — Full English architecture and API manual
- **GoDoc 包参考（[`doc.go`](./doc.go) & [`example_test.go`](./example_test.go)）** — 执行 `go doc github.com/gradii/signals` 查看包文档与可运行示例

## 核心亮点

- **强制显式 `*Runtime` 隔离、零全局状态**：所有响应式状态、依赖追踪栈与刷新队列均封装在显式创建的 `rt := signals.NewRuntime()` 实例中。不同 `Runtime` 实例之间**零共享可变状态**，可在任意多个独立 Goroutine（如 `t.Parallel()` 并发测试、多会话 TUI、SSR 请求协程、Actor 协程）中并行无锁运行；单个 `Runtime` 内部则保持 100% 单协程无锁极速路径。
- **无闪烁两阶段 Push-Pull 算法**：同步推脏标记（Push）配合基于双版本号（节点 `version` + `rt.graphEpoch`）的按需惰性轮询（Pull），彻底消除菱形依赖中间态闪烁（Glitch）与无效重算。
- **Non-Live 派生节点自动 GC**：`Computed` 与 `LinkedSignal` 仅在被活跃的 `Effect` / `Watch` 观察时才挂载反向订阅边；脱离引用的纯派生节点无需调用 `Destroy()` 即可自动被 Go GC 回收。
- **紧凑内存布局与稳态零分配**：
  - `Signal[int]`：**72 B**（仅 1 次堆分配）
  - `Computed[int]`：**240 B**（1 次堆分配）
  - `EffectRef`：**224 B**（1 次堆分配）
  - 稳态 `Signal.Set`、`Computed.Get`、`LinkedSignal` 重置、`AsReadonly()`、`SetScheduler` 唤醒与 `rt.Flush()` 均为 **`0 B/op, 0 allocs/op`**
- **`rt.NewResource` 与 `rt.ScheduleAsync` 跨协程精准桥接**：后台任务运行在独立 Goroutine 中，支持参数变更或销毁时自动取消 `context.Context`，并通过每个 `Runtime` 各自的双缓冲信箱精准投递回该 `Runtime` 所属协程的 `rt.Flush()`。
- **原生支持 WebAssembly**：同时支持原生多平台与 `GOOS=js GOARCH=wasm`。

## 安装

```bash
go get github.com/gradii/signals
```

## 快速开始

```go
package main

import (
	"fmt"

	"github.com/gradii/signals"
)

func main() {
	rt := signals.NewRuntime()

	count := rt.NewSignal(1)
	double := rt.NewComputed(func() int {
		return count.Get() * 2
	})

	destroyRef := rt.NewDestroyRef()
	defer destroyRef.Destroy()

	rt.Effect(func() {
		v := double.Get()
		fmt.Println("double =", v)
		rt.OnCleanup(func() {
			// 在下一次 Effect 重跑前或 Destroy() 时无追踪执行。
		})
	}, signals.EffectOptions{DestroyRef: destroyRef})

	rt.Batch(func() {
		count.Set(2)
		count.Update(func(c int) int { return c + 3 })
	})
	// Output:
	// double = 2
	// double = 10
}
```

## 核心 API 速查（`*signals.Runtime`）

| 方法 / 函数 | 说明 |
| --- | --- |
| `signals.NewRuntime(opts...)` | 创建独立隔离的单协程响应式 `*Runtime` 实例（可配置 `Scheduler` 与调试期 `OwnerCheck` / `signals.SerialGoroutines`）。 |
| `rt.NewSignal(initial, opts...)` | 可写响应式基础状态（`Get()`、`Set(v)`、`Update(fn)`、`AsReadonly()`）。 |
| `rt.NewComputed(fn, opts...)` | 严格只读、惰性记忆化派生状态（`Get()`）。内部任何信号写入均会直接 panic。 |
| `rt.NewLinkedSignal(fn, opts...)` | 随上游依赖变化自动重置、期间允许手动 `Set`/`Update` 覆盖的可写派生信号。 |
| `rt.NewLinkedSignalWithPrev(src, fn, opts...)` | 接收上一次 `{Source, Value}` 快照的历史感知型可写派生信号。 |
| `rt.Effect(fn, opts...)` / `rt.OnCleanup(fn)` | 响应式副作用，返回 `*EffectRef`（`Destroy()`），通过 `rt.OnCleanup` 注册清理并支持绑定 `*DestroyRef` 统一销毁。 |
| `rt.CreateWatch(fn, schedule, allowWrites)` | 面向自定义渲染器/框架的底层观察者原语（`Notify()`、`Run()`、`Cleanup()`、`Destroy()`）。 |
| `rt.NewDestroyRef()` | 绑定于该 `rt` 的销毁收集器（`OnDestroy(fn)`、`Destroy()`）。 |
| `rt.Untrack(fn)` / `rt.UntrackDo(fn)` | 在不向 `rt` 当前活跃消费者注册依赖的前提下执行读取操作。 |
| `rt.Batch(fn)` / `rt.Flush()` | 批量合并多次写入，并在所属协程按 FIFO 波次排空异步信箱与所有脏 `Effect`。 |
| `rt.SetScheduler(onSchedule)` | 将刷新时机挂载到外部 UI、WASM 或游戏帧循环（`onSchedule(rt.Flush)` 单次合并唤醒）。 |
| `rt.ScheduleAsync(fn)` | **并发安全信箱**：允许任意后台 Goroutine 向该 `rt` 投递状态变更回调，在下次 `rt.Flush()` 时执行。 |
| `rt.NewResource` / `rt.NewResourceWithOpt` | 声明式后台 Goroutine 异步加载器，内置自动 `context.Context` 取消与过期响应丢弃。 |

## 并发模型与事件循环接入

每个 `*signals.Runtime` 遵循严格的**单协程所有权契约**（同时允许不同 Goroutine 各自创建独立的 `*signals.Runtime` 并行运行）：

1. **严禁**在非所属的后台 Goroutine 中直接调用某个 `Runtime` 的 `Get()`、`Set()`、`Update()`、`rt.Effect()` 或 `rt.Flush()`。
2. **后台协程读取状态**：先在 `rt` 所属主协程读取出普通 Go 值快照（或通过 `Resource` 的 `params` 函数获取），再将普通值传给后台 Goroutine。
3. **后台协程写回状态**：使用 `rt.NewResource`，或通过 `rt.ScheduleAsync(func() { sig.Set(val) })` 投递进该 `rt` 的线程安全信箱，由所属主协程调用 `rt.Flush()` 统一消费（注意：`Scheduler` 回调会在发起投递的后台协程上被调用，仅用于线程安全地“按门铃”，切勿在后台协程的 `Scheduler` 内直接同步调用 `flush()`；完整的 5 种刷新模式详见 [`docs/guide.zh-CN.md` §2.7](./docs/guide.zh-CN.md#27-batchflush-与-setscheduler五种刷新用法全解)）。

```go
wake := make(chan struct{}, 1)
rt := signals.NewRuntime(signals.RuntimeOptions{
	Scheduler: func(_ func()) {
		select {
		case wake <- struct{}{}:
		default:
		}
	},
})

userID := rt.NewSignal(42)
profile := rt.NewResource(
	userID.Get, // 在 rt 所属主协程同步追踪依赖
	func(ctx context.Context, id int) (string, error) {
		// 在独立后台 Goroutine 中并发执行；一旦 userID 改变或销毁，ctx 自动取消！
		return fetchUserProfile(ctx, id)
	},
	signals.ResourceOptions[string]{DefaultValue: "loading..."},
)
defer profile.Destroy()

// 在主事件循环 / 渲染帧循环中驱动：
for {
	select {
	case <-wake:
		rt.Flush()
	case <-quit:
		return
	}
}
```

## 🤖 调试期全量契约守卫与 AI 辅助开发必读（`-tags=sigdebug` / `-race`）

`signals` 采用**物理隔离的双源码编译架构**：默认生产构建（`!race && !sigdebug`）编译 1:1 对齐 Angular `ngDevMode = false` 的零防御极速实现（`0 ns`、`0 B`、满血内联）；而 **`-tags=sigdebug` 或 `-race`** 则切换编译写满全量防御的 11 个 `*_debug.go` 替代实现，100% 当场拦截跨协程访问、`Resource` `loader` 碰信号、零值结构体调用、`Computed+Untrack` 偷写信号、`Resource params` 副作用、`EqualFn`/`String()` 只读违规与通知期重入。

**第三方项目开发、联调、跑单测以及使用 AI 编程助手时，请务必开启 `-tags=sigdebug` 或 `-race`**（默认在首次响应式操作时自动锁定所属协程 ID；若在 Godot/`graphics.gd` 等 CGo 主线程回调、`iter.Pull` 或串行 Actor 池等 `goid` 串行轮转环境中运行，可配置 `RuntimeOptions{OwnerCheck: signals.SerialGoroutines}` 或自定义主线程检查函数）：

```bash
go test -tags=sigdebug ./...                      # 零 CGO 开销开启全量契约与跨协程校验
go test -race ./...                               # 同时开启 Go Race Detector + signals 全量契约校验
GOOS=js GOARCH=wasm go test -tags=sigdebug ./...  # WebAssembly 单线程环境开启契约校验
go run -tags=sigdebug .                           # 本地开发调试运行
```

> 💡 **AI 接入提示**：仓库根目录内置符合行业标准的 **[`llms.txt`](./llms.txt)**（随 Go Module 缓存一起分发至 `$GOMODCACHE`），同时 `go doc github.com/gradii/signals` 亦内嵌完整调试规范。你也可以将 [`llms.txt` §5](./llms.txt) 中的 2 行规则片段直接粘贴到下游业务仓库的 `AGENTS.md` / `CLAUDE.md` 中，让 AI 自动使用 `-tags=sigdebug` 调试。
