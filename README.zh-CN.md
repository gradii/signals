# signals

[English](./README.md) | **简体中文**

面向 Go 1.27+ 的**零第三方依赖、零稳态分配（`0 allocs/op`）、纯单协程无锁** Push-Pull 细粒度响应式信号库（架构与原语设计 1:1 对齐 Angular Signals 的响应式图、`LinkedSignal`、`Watch`/`Effect` 以及并发异步 `Resource`）。

📖 **文档导航**：
- **[详细中文使用指南与架构手册 (`docs/guide.zh-CN.md`)](./docs/guide.zh-CN.md)** — 完整的架构原理、API 详解、并发规范、内存布局与 FAQ
- **[English Developer Guide & Architecture Manual (`docs/guide.md`)](./docs/guide.md)** — Full English architecture and API manual
- **GoDoc 包参考（[`doc.go`](./doc.go) & [`example_test.go`](./example_test.go)）** — 执行 `go doc github.com/gradii/signals` 查看包文档与可运行示例

## 核心亮点

- **纯单协程无锁图核心**：无 `Owner` 树、无全局 `Runtime` 单例、无热路径 `goid` 查询，所有信号读写、派生求值与 `Effect` 刷新均无任何互斥锁开销。
- **无闪烁两阶段 Push-Pull 算法**：同步推脏标记（Push）配合基于双版本号（节点 `version` + 全局 `graphEpoch`）的按需惰性轮询（Pull），彻底消除菱形依赖中间态闪烁（Glitch）与无效重算。
- **Non-Live 派生节点自动 GC**：`Computed` 与 `LinkedSignal` 仅在被活跃的 `Effect` / `Watch` 观察时才挂载反向订阅边；脱离引用的纯派生节点无需调用 `Destroy()` 即可自动被 Go GC 回收。
- **单缓存行紧凑布局与稳态零分配**：
  - `Signal[int]`：**64 B**（恰好装入 1 条 CPU Cache Line，仅 1 次堆分配）
  - `Computed[int]`：**232 B**（1 次堆分配）
  - `EffectRef`：**216 B**（1 次堆分配）
  - 稳态 `Signal.Set`、`Computed.Get`、`LinkedSignal` 重置、`AsReadonly()` 与 `Flush()` 均为 **`0 B/op, 0 allocs/op`**
- **`Resource` 与 `ScheduleAsync` 跨协程异步桥接**：后台任务运行在独立 Goroutine 中，支持参数变更或销毁时自动取消 `context.Context`，并通过全包唯一一把互斥锁保护的双缓冲信箱投递回主协程 `Flush()`。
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
	// 可选：在 -race 或 -tags=sigdebug 下绑定主循环协程所有权校验（生产构建为 0 开销空操作）。
	signals.BindGoroutine()

	count := signals.NewSignal(1)
	double := signals.NewComputed(func() int {
		return count.Get() * 2
	})

	destroyRef := signals.NewDestroyRef()
	defer destroyRef.Destroy()

	signals.Effect(func() {
		v := double.Get()
		fmt.Println("double =", v)
		signals.OnCleanup(func() {
			// 在下一次 Effect 重跑前或 Destroy() 时无追踪执行。
		})
	}, signals.EffectOptions{DestroyRef: destroyRef})

	signals.Batch(func() {
		count.Set(2)
		count.Update(func(c int) int { return c + 3 })
	})
	// Output:
	// double = 2
	// double = 10
}
```

## 核心 API 速查

| 原语 / 函数 | 说明 |
| --- | --- |
| `NewSignal(initial, opts...)` | 可写响应式基础状态（`Get()`、`Set(v)`、`Update(fn)`、`AsReadonly()`）。 |
| `NewComputed(fn, opts...)` | 严格只读、惰性记忆化派生状态（`Get()`）。内部任何信号写入均会直接 panic。 |
| `NewLinkedSignal(fn, opts...)` | 随上游依赖变化自动重置、期间允许手动 `Set`/`Update` 覆盖的可写派生信号。 |
| `NewLinkedSignalWithPrev(src, fn, opts...)` | 接收上一次 `{Source, Value}` 快照的历史感知型可写派生信号。 |
| `Effect(fn, opts...)` / `OnCleanup(fn)` | 响应式副作用，返回 `*EffectRef`（`Destroy()`），通过 `OnCleanup` 注册清理并支持绑定 `*DestroyRef` 统一销毁。 |
| `CreateWatch(fn, schedule, allowWrites)` | 面向自定义渲染器/框架的底层观察者原语（`Notify()`、`Run()`、`Cleanup()`、`Destroy()`）。 |
| `Untrack(fn)` / `UntrackDo(fn)` | 在不向当前活跃消费者注册依赖的前提下执行读取操作。 |
| `Batch(fn)` / `Flush()` | 批量合并多次写入，并在所属协程按 FIFO 波次排空异步信箱与所有脏 `Effect`。 |
| `SetScheduler(onSchedule)` | 将刷新时机挂载到外部 UI、WASM 或游戏帧循环（`onSchedule(Flush)` 单次合并唤醒）。 |
| `ScheduleAsync(fn)` | **并发安全信箱**：允许任意后台 Goroutine 投递状态变更回调，在主协程下次 `Flush()` 时执行。 |
| `NewResource` / `NewResourceWithOpt` | 声明式后台 Goroutine 异步加载器，内置自动 `context.Context` 取消与过期响应丢弃。 |

## 并发模型与事件循环接入

`signals` 遵循严格的**单协程所有权契约（Single-Goroutine Ownership Contract）**：

1. **严禁**在其他后台 Goroutine 中直接调用 `Get()`、`Set()`、`Update()`、`Effect()` 或 `Flush()`。
2. **后台协程读取状态**：先在所属主协程读取出普通 Go 值快照（或通过 `Resource` 的 `params` 函数获取），再将普通值传给后台 Goroutine。
3. **后台协程写回状态**：使用 `NewResource`，或通过 `signals.ScheduleAsync(func() { sig.Set(val) })` 投递进线程安全信箱，由所属主协程调用 `signals.Flush()` 统一消费。

```go
wake := make(chan struct{}, 1)
signals.SetScheduler(func(_ func()) {
	select {
	case wake <- struct{}{}:
	default:
	}
})

userID := signals.NewSignal(42)
profile := signals.NewResource(
	userID.Get, // 在主协程同步追踪依赖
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
		signals.Flush()
	case <-quit:
		return
	}
}
```

## 调试期协程所有权守卫（`-race` / `-tags=sigdebug`）

当开启 `-race` 或 `-tags=sigdebug` 编译时，在主循环入口调用 `signals.BindGoroutine()` 即可启用严格的运行时协程所有权校验：任何来自 `Resource` 后台 `loader` 或其他 Goroutine 的违规直接读写都会立即抛出结构化的 `*signals.CrossGoroutineError`。在标准生产构建中，所有校验钩子均编译为空内联函数（`0 ns`、`0 B` 开销）。
