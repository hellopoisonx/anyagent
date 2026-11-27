# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added
- **通用资源链接抽象与注册表 (`pkg/resource`)**：
  - 实现 `<type>://<path>` URI 解析与格式化（`Parse`、`IsLink`、`Format`），支持 `Query`/`Fragment` 拆分与类型小写归一化。
  - 提供 `Resolver`、`Writer` 接口与并发安全 `Registry`（`init()` 自注册、`ErrInvalidLink`/`ErrUnknownType`/`ErrReadOnly` 哨兵错误）及全局门面函数。
  - 新增上下文辅助方法 `WithWorkspace`/`WorkspaceFrom` 与 `WithAgentID`/`AgentIDFrom`。
- **内置资源提供方 (`pkg/resource/builtin`)**：
  - `manifest://`（`manifest.go`）：基于 `tools.StoreManifest`/`LoadManifest` 查询运行中/已完成/失败任务清单，支持 `offset`/`limit` 分片。
  - `file://`（`file.go`）：支持文件读写与目录列表（`offset`/`limit`/`hidden`/`meta`/`recursive`/`depth`），结合工作区与 `EvalSymlinks` 防止路径逃逸。
  - `agent://`（`agent.go`）：通过 `bus.FromContext` 发布 `agent.message`（`EventAgentMessage`）并维护按总线隔离的进程内信箱，随 `bus.OnClose` 自动清理。
  - `time://`（`time.go`）：支持 `+<duration>` 与 RFC3339 定时投递、`time://delivery/<id>` 状态查询；按总线管理 `Scheduler` 并经 `bus.OnClose` 自动停止定时器，到时写入目标可写资源或发布 `time.delivered`（`EventTimeDelivered`）。
- **测试覆盖**：新增 [pkg/resource/resource_test.go](pkg/resource/resource_test.go) 与 [pkg/resource/builtin/builtin_test.go](pkg/resource/builtin/builtin_test.go)。
- **资源系统提示模板 (`pkg/agent/prompts`)**：
  - 新增 `system/resource.md`（通过 `prompts.System("resource")` 加载），规范 `<type>://<path>` 资源链接语法、`read`/`write`/`expand_tool_result` 路由规则及 `file://`、`manifest://`、`agent://`、`time://` 内置 scheme 用法。
  - 在 `prompts_test.go` 新增 `TestSystem_Resource` 渲染测试。

### Changed
- **事件总线 (`pkg/bus`)**：新增 `WithBus`/`FromContext` 上下文透传与 `(*Bus).OnClose` 关闭钩子。
- **工具执行与元工具 (`pkg/tools`, `pkg/tools/meta`)**：
  - `Executor` 注入 `bus` 与 `agentID`，异步执行改用 `context.WithoutCancel(ctx)` 保留工作区等上下文值，并在 `results.go` 维护任务清单状态流转。
  - `read`、`write` 与 `expand_tool_result` 支持路由 `<type>://<path>` 与 `manifest://<id>`。
- **执行循环、上下文与入口 (`pkg/loop`, `pkg/ctxmgr`, `cmd/anyagent`)**：
  - `loop` 调用工具前注入 `resource.WithWorkspace`。
  - `ctxmgr.Track` 订阅 `agent.message` 与 `time.delivered`，并通过 `turnClosed`（兼容 `RoleAssistant` 与 `RoleNotification`）有序折叠到达消息。
  - `cmd/anyagent/main.go` 显式引入 `_ "anyagent/pkg/resource/builtin"` 触发内置提供方注册。
