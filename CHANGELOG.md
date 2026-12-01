# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added
- **内建工具统一基于 `pkg/resource` URI 路由 (`pkg/resource`, `pkg/resource/builtin`, `pkg/tools/meta`)**：
  - `pkg/resource` 新增 `Normalize`（普通路径默认归一为指定 scheme，保留含 `?`/`#` 的普通路径）、`ErrUnsupported` 哨兵错误与可选能力接口 `Editor`、`Globber`、`Grepper`、`Execer` 及对应 `Edit`/`Glob`/`Grep`/`Exec` 路由方法。
  - `pkg/resource/builtin` 为 `file://` 补齐 `Edit`/`Glob`/`Grep`/`Exec` 后端（统一遵守 workspace 边界与 symlink 校验），并为 `manifest://`、`agent://` 增加 `Grep` 支持。
  - `pkg/tools/meta` 全部 7 个内建工具（`read`/`write`/`edit`/`glob`/`grep`/`bash`/`expand_tool_result`）统一接收 `<type>://<path>` URI（普通路径兼容默认路由至 `file://`，`expand_tool_result` 默认 `manifest://`）并按资源类型分发到对应后端，移除工具层重复的本地 `os.*` 文件系统实现。
  - 同步更新 `pkg/agent/prompts/system/resource.md` 与对应单元测试。
- **租户级 Kubernetes `agent-sandbox` (gVisor `runsc`) 隔离与总线桥接 (`pkg/sandbox`, `pkg/worker`, `cmd/anyagent-worker`, `deploy/k8s`)**：
  - 新增 `pkg/worker` 与独立守护进程 `cmd/anyagent-worker`，承接原 `pkg/web` 中的会话生命周期、单会话并发运行互斥锁（`409 Conflict`）、`loop.Loop` 编排与工具审批门控，支持在每个租户专属的 gVisor 沙箱容器内以 `bus.WithPinnedTenant` 暴露 HTTP/2 (`h2c`) gRPC `BusService` 与 `/healthz` 探针。
  - 新增 `pkg/sandbox`：按租户动态编排 `agents.x-k8s.io/v1beta1` `Sandbox` CRD 及 `extensions.agents.x-k8s.io/v1beta1` `SandboxClaim`/`SandboxWarmPool` 预热池，固定 `spec.podTemplate.spec.runtimeClassName: "gvisor"`（`runsc`），提供冷启动出站事件缓冲、无环双向总线桥接（`web.*`/`config.*` → Sandbox，`web.reply`/`web.run.frame`/`checkpoint.*` ← Sandbox）及退场时自动销毁资源。
  - 新增跨节点故障检测与自动恢复（`pkg/sandbox`）：实现沙箱状态机（`booting`/`running`/`node_lost`/`restoring`/`failed`/`closed`）与 `sandbox.state_changed` 事件，提供 `Status`/`Statuses`/`RecoverTenant` 与 `InspectSandbox`（探测 Node/Pod 就绪与替换）；节点故障或流意外断开时自动清理旧 Sandbox、跨健康节点重建并通过 `PrepareRestoreHook`/`RestoreHook` 恢复会话与总线桥接。
  - 新增 `deploy/k8s/` 部署清单（`RuntimeClass` `gvisor`、`SandboxTemplate`、`SandboxWarmPool`、控制面 RBAC/`ClusterRole` 与 `SeaweedFS` 服务），更新 `Dockerfile`（新增打包 `anyagent-worker` 与 `anyagent-node-agent`）与 `docker-compose.dev.yml`（新增 `seaweedfs` 服务）。
- **每上下文事件异步 gVisor Checkpoint 与 SeaweedFS 存储 (`pkg/ctxmgr`, `pkg/checkpoint`, `cmd/anyagent-node-agent`)**：
  - `pkg/ctxmgr.Track` 在每次提交新 `Checkpoint` 节点后非阻塞异步发布 `checkpoint.context_updated`（`EventContextCheckpointed`）。
  - 新增 `pkg/checkpoint` 与节点代理守护进程 `cmd/anyagent-node-agent`（`DaemonSet`）：按租户单飞合并（single-flight）调度，控制面通过 `NodeClient` 按 Pod 所在节点路由 dump/restore/stage，由目标节点本地执行 `runsc checkpoint --image-path=<unique-dir> --leave-running --exclude-committed-zero-pages`，同步打包 `memory/`、`/workspace` 与容器 overlayfs `rootfs/` 上层变更并通过 `io.Pipe` 直传 SeaweedFS Filer（含 `latest.json` 清单），结算后发布 `checkpoint.stored`/`checkpoint.failed`/`checkpoint.restored`/`checkpoint.restore_failed` 事件。
  - 恢复路径同时支持 `containerd-shim-runsc-v1` 启动前恢复（预选健康节点调用 `/v1/stage` 并为替换 `Sandbox` 注入 `dev.gvisor.internal.restore.host-image-path` 与已还原 `/workspace` `hostPath`）及节点侧 OCI bundle 替换恢复（自动发现 `config.json`、`state`/`kill`/`delete`/`create`/`restore --background=false`）。
  - `deploy/k8s/controlplane-and-seaweedfs.yaml` 将 `seaweedfs` 升级为带 `PersistentVolumeClaim` 的 `StatefulSet`，移除控制面单机 `hostPath`，新增 `anyagent-node-agent` `DaemonSet`。
  - 测试覆盖：新增 [pkg/sandbox/sandbox_test.go](pkg/sandbox/sandbox_test.go)、[pkg/sandbox/node_recovery_test.go](pkg/sandbox/node_recovery_test.go)、[pkg/checkpoint/checkpoint_test.go](pkg/checkpoint/checkpoint_test.go)、[pkg/checkpoint/nodeagent_test.go](pkg/checkpoint/nodeagent_test.go)、[pkg/worker/worker_test.go](pkg/worker/worker_test.go)、[pkg/bus/protocol_test.go](pkg/bus/protocol_test.go) 与 [pkg/ctxmgr/checkpoint_event_test.go](pkg/ctxmgr/checkpoint_event_test.go)。
- **事件总线 Connect-Go gRPC SC 架构 (`pkg/bus`, `cmd/anyagent`)**：
  - 新增 `pkg/bus/buspb/bus.proto` 及 `buspb`/`buspbconnect` 生成代码，基于 `connectrpc.com/connect`（`connect.WithGRPC()` 标准 gRPC 线协议 + HTTP/2 `h2c`）暴露 `Publish`、`Stream`、`CloseTenant` RPC。
  - `pkg/bus` 抽离内部 `transport` 接口，保持既有进程内 `*Bus`/`*Manager` 语义不变；新增 `Server`（`NewServer`、`Listen`、`WithPinnedTenant`、`WithTenantAuthorizer`，支持 TCP 与每租户 gVisor 容器专属 Unix Domain Socket 租户绑定隔离）与客户端（`DialTenant`、`NewClientBus`、`DialRemoteManager`、`NewRemoteManager`，通过 `Stream` `SubAck` 就绪屏障与单流本地按 `AgentID` FIFO 派发消除竞态与重入死锁，并透传 `OnClose` 钩子）。
  - `cmd/anyagent` 新增可选环境变量 `ANYAGENT_BUS_LISTEN` 与 `ANYAGENT_BUS_ADDR`。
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
- **工具权限分级与审批门禁 (`pkg/tools`)**：
  - 新增 `Permission` 分级（`approval.go`）：工具通过可选的 `Permissioner` 接口声明 `read`/`write`/`exec`，未声明者按 `exec` 处理，`Register` 对非法分级 panic；`PermissionOf` 查询已注册工具的分级。内置工具中 `read`/`glob`/`grep`/`expand_tool_result` 为 `read`，`write`/`edit` 为 `write`，`bash` 为 `exec`。
  - 新增 `ApprovalMode`：`yolo` 放行全部工具，`write` 放行 `read`/`write`，`read_only` 仅放行 `read`，`ask` 全部审批。`ParseApprovalMode` 归一化别名（`read only`/`read-only`/`readonly`），未知值返回 `ErrInvalidApprovalMode`；空值即 `yolo`，既有调用方行为不变。
  - `Executor.Run` 在参数校验之后、同步执行与 `async` 后台派发之前调用 `awaitApproval`：超出当前模式放行范围的调用以 `ApprovalRequest`（`callID`/`name`/`arguments`/`permission`/`createdAt`）登记为挂起并阻塞，`async` 占位结果只在审批通过后返回。
  - `ResolveApproval` 裁决挂起调用，未知或已裁决的 `callID` 返回 `ErrApprovalNotFound`；拒绝时返回 `error:` 工具结果并携带 `reason`，执行循环继续。`remember: true` 按工具名在会话内记忆结论（`RememberedTools`）：记住的同意使后续同工具调用不再询问，记住的拒绝则直接拦截。
  - `SetApprovalMode` 运行时切换模式，新模式可自动放行的挂起调用立即放行；`CancelApprovals` 拒绝并解除全部挂起调用；等待方 ctx 取消时挂起请求被丢弃（发布拒绝的 `approval_resolved`），迟到的裁决返回 `ErrApprovalNotFound`。
  - 发布总线事件 `tools.approval_requested`（`ApprovalRequest`）与 `tools.approval_resolved`（`ApprovalResolution`）供观测；`WithApprovalObserver`/`ApprovalObserver` 在等待方协程上同步回调 `OnRequested`/`OnResolved`。
- **执行循环 (`pkg/loop`)**：
  - 新增 `Options.ApprovalMode`（`loop.New` 归一化并校验）与 `Loop` 的 `ApprovalMode`/`SetApprovalMode`/`PendingApprovals`/`RememberedTools`/`ResolveApproval`/`CancelApprovals`。
  - `loop.Run` 通过 `tools.WithApprovalObserver` 把审批生命周期转发为 SSE 事件 `approval_required`（`callID`/`name`/`arguments`/`permission`）与 `approval_resolved`（`callID`/`name`/`approved`/`remember`）。
- **审批 Web API (`pkg/web`)**：
  - `POST /api/agents` 新增可选 `approvalMode`（接受别名，非法值返回 `400`）；创建响应、会话列表与详情均返回 `approvalMode`，详情另返回 `pendingApprovals` 与 `rememberedTools`。
  - 新增 `PATCH /api/agents/:id`（`{"approvalMode": …}`，运行时切换）、`GET /api/agents/:id/approvals`（挂起列表，无挂起时为 `[]`）与 `POST /api/agents/:id/approvals/:callID`（`{"approved", "remember", "reason"}`；缺少 `approved` 返回 `400`，`callID` 未知或已裁决返回 `404`）。审批接口不占用会话的单运行槽位，可在 `/runs` 流式响应进行期间调用。
- **测试与文档**：
  - [pkg/tools/approval_test.go](pkg/tools/approval_test.go)：模式 × 分级矩阵、拒绝、`remember`、总线事件与观察者回调、`async` 派发前拦截、ctx 取消、参数校验先于门禁、`SetApprovalMode` 放行与 `CancelApprovals`。
  - [pkg/tools/meta/permission_test.go](pkg/tools/meta/permission_test.go)：内置工具分级；[pkg/web/approval_test.go](pkg/web/approval_test.go)：HTTP + SSE 端到端（提示与批准、拒绝、`ask` 记忆、`async` 门禁、客户端断开、端点校验）。
  - `README.md` HTTP API 章节补充审批模式表、`PATCH` 与审批接口、新增的 SSE 事件。
- **TUI 工具审批卡片 (`cmd/tui`)**：
  - 新增 `ANYAGENT_APPROVAL_MODE` 选择会话的审批模式（`yolo` 默认 / `write` / `read_only` / `ask`），由 `createAgent` 随 `approvalMode` 提交，并显示在启动横幅（`approval=<mode>`）。
  - `sseEvent` 新增 `permission`/`approved`/`remember` 字段；收到 SSE `approval_required` 时 `run` 调用 `askApproval` 打印卡片（工具名、权限分级、`callID`、`json.Indent` 两空格缩进后的参数，非法 JSON 原样回退）并阻塞读取裁决。
  - 裁决复用主循环的 stdin `*bufio.Scanner`（`kbd`）读取，不另起 `os.Stdin` 读取以免与主循环的缓冲抢数据：`y`/`n` 仅作用于本次调用，`a`/`d` 同时按工具名在会话内记忆（`remember`），行内其余内容作为 `reason` 随拒绝返回给模型；非法输入重新提示。
  - `resolve` 经 `POST /api/agents/:id/approvals/:callID`（`url.PathEscape(callID)`，非 `200` 视为失败）提交裁决，期间 `/runs` 流保持打开；`approval_resolved` 渲染为 `[approval] <tool> approved|denied [(remembered)]`。
  - 提交失败或卡片处 stdin 关闭时 `run` 返回错误并断开 `/runs` 流，后端取消运行，工具不会执行。
  - 新增 [cmd/tui/main_test.go](cmd/tui/main_test.go)：`TestParseVerdict` 解析矩阵；`TestApprovalCard` 以脚本化模型和真实 `pkg/web`/executor 在 `ask` 模式下端到端驱动 `main`（记忆的同意、带原因的拒绝、stdin 关闭放弃），并经代理注入 `baseURL` 补齐 TUI 无 baseURL 参数的空白。
- **工具租户隔离可见性与启用状态 (`pkg/tools`)**：
  - 新增 `Visibility`（`VisibilityPreinstalled` = `"preinstalled"` 全租户可见、`VisibilityTenant` = `"tenant"` 仅归属租户可见，附 `Valid()` 校验）与 `Definition`（内嵌 `ai.Tool`，增加 `Visibility`/`TenantID`/`Enabled` 字段）。
  - 注册表改为受 `sync.RWMutex` 保护的 `(tenantID, name)` 双键映射，新增 `LookupForTenant`、`DefinitionOf`/`DefinitionForTenant`、`PermissionForTenant`、`NamesForTenant`、`DefinitionsForTenant`；同名的租户级注册覆盖 `preinstalled` 工具（可覆盖实现或单独禁用），`Names*`/`Definitions*` 自动过滤 `Enabled == false` 的工具。
  - 测试覆盖：[pkg/tools/exec_test.go](pkg/tools/exec_test.go) 新增 `TestVisibilityAndTenantIsolation`、`TestEnabledFlag`、`TestRegisterVisibilityValidation`；[pkg/tools/meta/permission_test.go](pkg/tools/meta/permission_test.go) 校验全部内置工具均为 `preinstalled` 且启用。

### Changed
- **Web 层纯总线解耦 (`pkg/web`, `pkg/bus`)**：
  - `pkg/bus` 新增租户生命周期钩子（`OnTenant`/`OnCloseTenant`/`SetDefaultTenantHook`/`Tenants`）、客户端断流回调（`WithDisconnectHook`）与 `web.*` 请求/响应/流式帧协议（`Call`/`CallWithTrace`/`Reply`/`PublishRaw`）。
  - 重构 `pkg/web` 使其仅依赖 `pkg/bus`（移除对 `pkg/loop`、`pkg/tools`、`pkg/ai` 等运行时包的直接引用），所有会话 CRUD、SSE 流式运行、断连取消与审批接口均通过租户总线事件驱动，彻底与后端 k8s gVisor worker 解耦。
- **控制面入口与脚本适配 (`cmd/anyagent`, `scripts`, `cmd/tui`, `pkg/web`)**：
  - `cmd/anyagent/main.go` 新增 `ANYAGENT_SANDBOX_MODE`（`local`/`k8s`/`none`）、`ANYAGENT_K8S_API_SERVER`/`ANYAGENT_K8S_NAMESPACE`/`ANYAGENT_K8S_WARM_POOL`、`ANYAGENT_WORKER_IMAGE`、`ANYAGENT_RUNTIME_CLASS`、`ANYAGENT_SEAWEEDFS_FILER_URL`/`ANYAGENT_SEAWEEDFS_PREFIX`、`ANYAGENT_NODE_AGENT_PORT`/`ANYAGENT_NODE_AGENT_TOKEN`、`ANYAGENT_RESTORE_STRATEGY` 与 `ANYAGENT_RUNSC_*`/`ANYAGENT_CONTAINER_ID` 环境变量，按模式装配本地 worker、k8s 沙箱编排与 checkpoint/restore 钩子。
  - [scripts/smoke.go](scripts/smoke.go)、[scripts/e2e_deepseek/main.go](scripts/e2e_deepseek/main.go) 及新增的 [pkg/web/worker_test.go](pkg/web/worker_test.go)、[cmd/tui/worker_test.go](cmd/tui/worker_test.go) 适配纯总线架构，挂载 `worker.AttachManager(buses)`。
- **事件总线 (`pkg/bus`)**：新增 `WithBus`/`FromContext` 上下文透传与 `(*Bus).OnClose` 关闭钩子。
- **工具执行与元工具 (`pkg/tools`, `pkg/tools/meta`)**：
  - `Executor` 注入 `bus` 与 `agentID`，异步执行改用 `context.WithoutCancel(ctx)` 保留工作区等上下文值，并在 `results.go` 维护任务清单状态流转。
  - `read`、`write` 与 `expand_tool_result` 支持路由 `<type>://<path>` 与 `manifest://<id>`。
- **执行循环、上下文与入口 (`pkg/loop`, `pkg/ctxmgr`, `cmd/anyagent`)**：
  - `loop` 调用工具前注入 `resource.WithWorkspace`。
  - `ctxmgr.Track` 订阅 `agent.message` 与 `time.delivered`，并通过 `turnClosed`（兼容 `RoleAssistant` 与 `RoleNotification`）有序折叠到达消息。
  - `cmd/anyagent/main.go` 显式引入 `_ "anyagent/pkg/resource/builtin"` 触发内置提供方注册。
- **会话注销 (`pkg/web` → `pkg/worker`)**：`DELETE /api/agents/:id` 在关闭租户总线前调用 `loop.CancelApprovals`，拒绝挂起审批并解除其对运行循环的阻塞（现已随 Web 层总线解耦迁入 `pkg/worker`）。
- **工具接口、执行器与内置元工具 (`pkg/tools`, `pkg/tools/meta`)**：
  - `Tool.Definition()` 返回类型由 `ai.Tool` 改为 `Definition`；`Register` 在 `Visibility` 非法、`preinstalled` 设置 `TenantID` 或 `tenant` 缺少 `TenantID` 时 panic。
  - `Lookup`/`PermissionOf`/`Names`/`Definitions` 收窄为 `preinstalled` 视图；`NewExecutor(b, tenantID, agentID)` 绑定租户，`Executor.Run` 对跨租户不可见工具返回 `unknown tool`，对已禁用工具在参数校验与审批前返回 `tool "<name>" is disabled`。
  - 7 个内置元工具（`bash`/`read`/`write`/`edit`/`glob`/`grep`/`expand_tool_result`）全部声明 `VisibilityPreinstalled` 与 `Enabled: true`。
- **执行循环 (`pkg/loop`)**：`loop.New` 向 `tools.NewExecutor` 传入 `ctx.TenantID`，`loop.Run` 改用 `tools.DefinitionsForTenant(l.ctx.TenantID)` 下发当前租户可见且启用的工具定义。
