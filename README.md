# anyagent

anyagent 是一个基于 Go 语言实现的事件驱动型多租户自主智能体（Agent）运行时与控制面服务。系统通过异步事件总线解耦控制面（`pkg/web`）与执行面（`pkg/worker`），支持本地进程内运行或部署到 Kubernetes + gVisor（`agent-sandbox` / `runsc`）租户沙箱，配合 `anyagent-node-agent` 与 SeaweedFS 实现异步状态快照与跨节点恢复，提供基于 etcd 的租户动态配置、OpenTelemetry + Grafana LGTM 全链路可观测性，以及内置 htmx Web UI、HTTP REST/SSE 接口和终端客户端（TUI）。

## 架构与数据流

```text
cmd/tui / 浏览器 (内置 frontend/ htmx UI)
                 │  HTTP REST / SSE / htmx partials (Bearer 鉴权 + 租户隔离)
                 ▼
      cmd/anyagent ── pkg/web (Gin 控制面，不直接持有 loop.Loop)
                 │  pkg/webproto (pkg/webproto/rpc)
                 ▼
      pkg/bus.Manager (按租户隔离 FIFO 总线 / Connect-gRPC 远程总线)
        ├──▶ pkg/config (etcd 租户配置监听，经 OnTenant / OnCloseTenant 挂载)
        ├──▶ pkg/checkpoint ──▶ pkg/checkpoint/nodeagent (cmd/anyagent-node-agent) ──▶ SeaweedFS
        └──▶ [可选: pkg/sandbox K8s gVisor 桥接]
                 │
                 ▼
      pkg/worker (本地模式进程内 / k8s 或远程模式独立 cmd/anyagent-worker)
                 │
                 ▼
            pkg/loop (ReAct 执行循环，默认 MaxTurns: 8)
       ┌─────────┼──────────────┐
       ▼         ▼              ▼
  pkg/agent  pkg/ctxmgr    pkg/tools.Executor ◀──▶ pkg/resource
 (预算/审计  (不可变链 +   (同步/异步工具 + 审批门禁   (file://, agent://,
  提示词/技能) Head 压缩)    + meta/ 内置工具)        manifest://, time://)
                 │
                 ▼
            pkg/ai (OpenAI Responses 流式协议: deepseek, openai)

      pkg/telemetry + pkg/logs ──(OTLP/HTTP)──▶ Grafana LGTM (Tempo / Prometheus / Loki)
```

## 核心设计

### 1. 异步事件总线与解耦协议 (`pkg/bus`, `pkg/webproto`)
- **租户物理隔离**：`bus.Manager` 为每个租户维护独立总线实例；单租户内按 `AgentID` 建立串行 FIFO 队列，不同 Agent 之间并行处理，同时支持 Connect-gRPC 跨进程远程通信（`pkg/bus/buspb`）。
- **控制面与执行面解耦**：`pkg/web` 仅通过 `pkg/webproto`（及轻量零运行时依赖子包 `pkg/webproto/rpc`）定义的 `web.*` 总线协议与 `pkg/worker` 交互，不直接实例化 `loop.Loop`；`pkg/sandbox` 仅依赖 `pkg/webproto/rpc` 与 `pkg/ctxmgr/event`，避免将模型或工具运行时拉入基础设施层。

### 2. 状态链、上下文与异步快照 (`pkg/ctxmgr`, `pkg/checkpoint`)
- **不可变 Checkpoint 链**：`pkg/ctxmgr` 以单向链表记录会话历史，每次状态更新由前驱衍生新节点，通过移动 `Head` 指针实现无深拷贝上下文压缩，并在每轮推理前注入系统状态提醒（`<system_reminder>`）及待合并的异步工具通知。
- **异步容器快照与恢复**：每次提交上下文 Checkpoint 时发布轻量事件 `checkpoint.context_updated`（`pkg/ctxmgr/event`）；配置 `ANYAGENT_SEAWEEDFS_FILER_URL` 后，`pkg/checkpoint` 通过 `cmd/anyagent-node-agent`（或本地 `runsc` 后端）异步导出 gVisor 容器内存镜像并上传至 SeaweedFS，支持节点故障时跨节点恢复。

### 3. 租户 Worker 与 ReAct 执行循环 (`pkg/worker`, `pkg/loop`, `pkg/agent`)
- **租户 Worker (`pkg/worker`)**：承接所有 `web.*` RPC，管理会话生命周期、定时任务（Routines）、单会话并发运行锁（并发运行返回 `409 Conflict`）、租户归属校验以及工作目录边界限制（`ANYAGENT_WORKSPACE`）。
- **ReAct 执行循环 (`pkg/loop`)**：每轮依次完成上下文装配（`ctxmgr.assemble`）、流式模型调用（`ai.GenerateStream`）、审批门禁与同步/异步工具分发，直至无工具调用且无待处理异步通知。

### 4. 模型适配层、内置工具与资源系统 (`pkg/ai`, `pkg/tools`, `pkg/resource`)
- **模型适配 (`pkg/ai`)**：统一抽象 OpenAI Responses API 协议的 `Generate` / `GenerateStream`，内置 `deepseek` 与 `openai` 适配器，实时流式输出正文与思考推理（reasoning）。
- **资源解析 (`pkg/resource`)**：提供 `<type>://<path>` 统一资源定位与 `builtin/` 实现（`file://`、`agent://`、`manifest://`、`time://`）。
- **内置工具 (`pkg/tools/meta`)**：支持同步及 `async: true` 后台异步调用、超大输出分页展开以及四级工具审批门禁。

| 工具名称 | 功能说明 | 核心参数 |
| :--- | :--- | :--- |
| `bash` | 执行 Shell 命令并返回标准输出与标准错误合并内容 | `command`（命令内容）、`cwd`（工作目录）、`timeout`（超时时间，默认 60s，最大 3600s） |
| `read` | 读取文件文本内容或列出目录条目 | `path`（路径）、`offset`/`limit`（行号范围分片）、`recursive`/`depth`（目录递归）、`hidden`（包含隐藏文件） |
| `write` | 创建新文件或覆盖写入文件内容 | `path`（文件路径）、`content`（写入内容） |
| `edit` | 基于精确字符串匹配执行文件局部替换 | `path`（文件路径）、`old`（待替换文本，须唯一）、`new`（新文本）、`all`（是否替换全部出现位置） |
| `glob` | 根据通配符模式匹配文件路径 | `pattern`（匹配模式）、`path`（基准路径） |
| `grep` | 基于正则表达式在文件中检索内容 | `pattern`（正则表达式）、`path`（搜索路径）、`case`（区分大小写） |
| `expand_tool_result` | 分页读取被截断的超长工具输出结果 | `call_id`（截断存根中的调用 ID）、`offset`（字节偏移量）、`limit`（分页大小，默认 4096） |

### 5. K8s gVisor 沙箱、动态配置与可观测性 (`pkg/sandbox`, `pkg/config`, `pkg/telemetry`)
- **租户沙箱 (`pkg/sandbox`)**：在 `ANYAGENT_SANDBOX_MODE=k8s` 下按租户编排 Kubernetes `agent-sandbox`（`RuntimeClass: gvisor`）与可选 WarmPool，桥接控制面与沙箱内 `anyagent-worker` 的总线流量，并在节点失联时协调快照恢复。
- **租户配置中心 (`pkg/config`)**：每个租户的配置以单个 JSON 文档存储于 etcd（`{Prefix}/{tenantID}`），通过 `buses.OnTenant` / `buses.OnCloseTenant` 自动启停轮询并发布 `config.loaded` / `config.changed`。
- **可观测性 (`pkg/telemetry`, `pkg/logs`)**：标准日志仅输出元数据，原始上下文与模型/工具负载仅在启用 OTLP 时通过 `logs.EmitPayload` 导出至 Grafana LGTM；跨 HTTP、Connect-gRPC、沙箱与节点代理全程透传 W3C `traceparent`。

## 环境要求

- **Go**：1.27 及以上版本（`go.mod` 为 `1.27.2`）
- **Docker / Docker Compose**（可选，用于本地完整开发栈：`etcd` + `SeaweedFS` + `Grafana otel-lgtm` + `anyagent`）
- **Kubernetes + gVisor (`runsc`)**（可选，仅 `ANYAGENT_SANDBOX_MODE=k8s` 生产/沙箱模式需要）

## 快速开始

### 1. 本地直接运行

`pkg/web` 默认开启鉴权失败关闭（fail-closed）：未配置令牌时 `/api/*` 与 `/ui/*` 返回 `401 Unauthorized`。本地开发可显式开启无鉴权模式（或配置 `ANYAGENT_WEB_AUTH_TOKENS` / `ANYAGENT_WEB_AUTH_TOKEN`）：

```bash
# 启动控制面与本地内置 Worker（默认监听 :8080）
ANYAGENT_WEB_ALLOW_INSECURE_NO_AUTH=1 go run ./cmd/anyagent
```

服务启动后可直接通过浏览器访问内置 htmx Web UI：`http://127.0.0.1:8080/`。

也可在另一终端启动交互式 TUI 客户端：

```bash
export DEEPSEEK_API_KEY="your-deepseek-api-key"
export ANYAGENT_ADAPTER="deepseek"
export ANYAGENT_MODEL="deepseek-flash"

go run ./cmd/tui
```

在 TUI 会话中直接输入指令即可交互：`/agent` 输出当前会话 ID，`/quit` 退出会话。

### 2. 使用 Docker Compose 部署开发栈

`docker-compose.dev.yml` 编排了 `etcd`、`SeaweedFS`、`Grafana otel-lgtm` 与 `anyagent`（已自动配置本地开发无鉴权与 OTLP 导出）：

```bash
docker compose -f docker-compose.dev.yml up --build
```

启动后宿主机本地回环端口映射如下：
- `anyagent`（Web UI + HTTP/SSE API）：`http://127.0.0.1:8080`
- `Grafana`（`otel-lgtm` 预置概览与上下文看板）：`http://127.0.0.1:3000`（OTLP gRPC `127.0.0.1:4317`，OTLP HTTP `127.0.0.1:4318`）
- `etcd`：`127.0.0.1:2379`
- `SeaweedFS`：Filer `127.0.0.1:8888`，Master `127.0.0.1:9333`

## 环境变量

### 控制面服务端 (`cmd/anyagent`)

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ANYAGENT_ADDR` | `:8080` | HTTP/SSE 控制面监听地址 |
| `ANYAGENT_WEB_AUTH_TOKENS` | - | 逗号分隔的 `<token>=<tenantID>` 静态令牌映射；租户为 `*` 表示跨租户管理员权限 |
| `ANYAGENT_WEB_AUTH_TOKEN` | - | 单一静态 Bearer 令牌（未设 `ANYAGENT_WEB_AUTH_TOKENS` 时按 `X-Anyagent-Tenant` 请求头或 `"default"` 授权） |
| `ANYAGENT_WEB_ALLOW_INSECURE_NO_AUTH` | `false` | 设为 `1`/`true` 显式允许未鉴权访问 `/api/*` 与 `/ui/*`（仅限本地/开发环境） |
| `ANYAGENT_RATE_LIMIT_RPS` | `0`（关闭） | 单客户端令牌桶限流速率（每秒请求数） |
| `ANYAGENT_RATE_LIMIT_BURST` | `0` | 限流突发容量（配合 `ANYAGENT_RATE_LIMIT_RPS` 使用） |
| `ANYAGENT_BUS_LISTEN` | - | 启动控制面 Connect-gRPC 总线监听地址（与 `ANYAGENT_BUS_ADDR` 互斥） |
| `ANYAGENT_BUS_ADDR` | - | 连接外部远程 Connect-gRPC 总线地址（与 `ANYAGENT_BUS_LISTEN` 互斥；设置后默认 `ANYAGENT_SANDBOX_MODE=none`） |
| `ANYAGENT_BUS_AUTH_TOKEN` | - | 总线 Bearer 鉴权令牌；启用 `ANYAGENT_BUS_LISTEN` 时必填（除非开启无鉴权标志） |
| `ANYAGENT_BUS_ALLOW_INSECURE_NO_AUTH` | `false` | 设为 `1`/`true` 允许总线监听端无令牌启动（仅限本地/开发环境） |
| `ANYAGENT_BUS_ALLOW_CLOSE_TENANT` | `false` | 设为 `1`/`true` 允许远程调用 `CloseTenant` RPC |
| `ANYAGENT_SANDBOX_MODE` | `local`（设置 `ANYAGENT_BUS_ADDR` 时为 `none`） | 执行面模式：`local`（进程内 Worker）、`k8s`（K8s gVisor 沙箱）、`none`（外部连接） |
| `ANYAGENT_K8S_API_SERVER` | 集群内自动发现 | Kubernetes API Server 地址（为空时读取 `KUBERNETES_SERVICE_HOST`/`PORT` 与 ServiceAccount） |
| `ANYAGENT_K8S_NAMESPACE` | `anyagent` | 沙箱 Pod/CRD 所在命名空间 |
| `ANYAGENT_WORKER_IMAGE` | `anyagent:latest` | 沙箱内 `anyagent-worker` 容器镜像 |
| `ANYAGENT_RUNTIME_CLASS` | `gvisor` | 沙箱 Pod 使用的 Kubernetes `RuntimeClass` |
| `ANYAGENT_K8S_WARM_POOL` | - | 可选 WarmPool 名称；非空时 `ANYAGENT_RESTORE_STRATEGY` 默认切换为 `node-agent` |
| `ANYAGENT_RESTORE_STRATEGY` | `shim`（启用 WarmPool 时为 `node-agent`） | 跨节点恢复策略：`shim` 或 `node-agent` |
| `ANYAGENT_SEAWEEDFS_FILER_URL` | - | SeaweedFS Filer 地址；非空时启用异步 gVisor Checkpoint 上传与恢复 |
| `ANYAGENT_SEAWEEDFS_PREFIX` | `/checkpoints` | SeaweedFS 中快照存储路径前缀 |
| `ANYAGENT_NODE_AGENT_PORT` | `9091` | `k8s` 模式下访问各节点 `anyagent-node-agent` 的端口 |
| `ANYAGENT_NODE_AGENT_TOKEN` | - | 访问 `anyagent-node-agent` 的 Bearer 鉴权令牌 |
| `ANYAGENT_RUNSC_BIN` | `runsc` | 本地快照模式使用的 `runsc` 可执行文件路径 |
| `ANYAGENT_RUNSC_ROOT` | - | 本地快照模式传递给 `runsc --root=...` 的根目录 |
| `ANYAGENT_CONTAINERD_BUNDLE_ROOT` | - | 本地快照模式使用的 containerd bundle 根目录 |
| `ANYAGENT_CONTAINER_ID` | - | 本地快照模式目标容器 ID |
| `ANYAGENT_WORKSPACE` | - | 本地快照模式记录的工作目录路径 |
| `ANYAGENT_ETCD_ENDPOINTS` | `localhost:2379` | etcd 连接端点，多节点以逗号分隔 |
| `ANYAGENT_ETCD_PREFIX` | `/anyagent/config` | etcd 租户配置键前缀 |
| `ANYAGENT_ETCD_INTERVAL` | `5s` | etcd 租户配置轮询间隔 |
| `ANYAGENT_LOG_LEVEL` | `info` | 日志级别（`debug`/`info`/`warn`/`error`），所有后端二进制通用 |
| `ANYAGENT_LOG_FORMAT` | `console` | 设为 `json` 输出 JSON 结构化日志，所有后端二进制通用 |
| `OTEL_*` | - | 标准 OpenTelemetry 环境变量（如 `OTEL_EXPORTER_OTLP_ENDPOINT`、`OTEL_SERVICE_NAME`、`OTEL_SDK_DISABLED`）；`k8s` 模式下会自动透传至 Worker Pod |

### 租户 Worker (`cmd/anyagent-worker`)

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ANYAGENT_TENANT_ID` | - | Worker 绑定的租户 ID；配置 `ANYAGENT_BUS_ADDR` 时必填，用于严格租户隔离 |
| `ANYAGENT_BUS_ADDR` | - | 主动拨号的控制面 Connect-gRPC 总线地址；为空时进入被动监听模式 |
| `ANYAGENT_WORKER_LISTEN` | `:9090` | 未设置 `ANYAGENT_BUS_ADDR` 时的 Connect-gRPC 监听地址 |
| `ANYAGENT_WORKSPACE` | - | 可选工作区根目录；设置后通过 `worker.WithWorkspaceRoot` 限制会话工作目录越界 |

### 节点快照代理 (`cmd/anyagent-node-agent`)

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ANYAGENT_SEAWEEDFS_FILER_URL` | 必填 | SeaweedFS Filer 地址 |
| `ANYAGENT_SEAWEEDFS_PREFIX` | `/checkpoints` | SeaweedFS 快照存储前缀 |
| `ANYAGENT_NODE_AGENT_LISTEN` | `:9091` | HTTP 监听地址 |
| `ANYAGENT_NODE_AGENT_TOKEN` | - | Bearer 鉴权令牌；未设置且未开启无鉴权标志时拒绝启动 |
| `ANYAGENT_NODE_AGENT_ALLOW_INSECURE_NO_AUTH` | `false` | 设为 `1`/`true` 允许无鉴权启动（仅限本地/开发环境） |
| `ANYAGENT_RUNSC_BIN` | `runsc` | `runsc` 可执行文件路径 |
| `ANYAGENT_RUNSC_ROOT` | `/run/containerd/runsc/k8s.io` | `runsc --root=...` 状态目录 |
| `ANYAGENT_CONTAINERD_BUNDLE_ROOT` | `/run/containerd/io.containerd.runtime.v2.task/k8s.io` | containerd bundle 根目录 |
| `ANYAGENT_KUBELET_PODS_DIR` | `/var/lib/kubelet/pods` | kubelet Pod 卷根目录 |
| `ANYAGENT_RESTORE_STAGE_DIR` | `/var/lib/anyagent/restore` | 恢复镜像暂存目录 |
| `ANYAGENT_WORKSPACE_VOLUME` | `workspace` | Pod 内工作区卷名称 |

### 终端客户端 (`cmd/tui`)

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ANYAGENT_URL` | `http://127.0.0.1:8080` | anyagent 控制面访问根地址 |
| `ANYAGENT_AUTH_TOKEN` | - | 可选 Bearer 令牌，用于访问启用鉴权的控制面 `/api/*` 接口 |
| `ANYAGENT_TENANT` | - | 可选 `X-Anyagent-Tenant` 请求头，指定目标租户 |
| `ANYAGENT_ADAPTER` | `deepseek` | 模型适配器标识（`deepseek` / `openai`） |
| `ANYAGENT_MODEL` | `deepseek-flash` | 请求的模型名称 |
| `ANYAGENT_APPROVAL_MODE` | `yolo` | 工具审批模式（`yolo` / `write` / `read_only` / `ask`）；挂起审批时终端打印审批卡片（`y`/`n` 本次，`a`/`d` 记忆） |
| `DEEPSEEK_API_KEY` | - | 创建会话时提交给后端的 DeepSeek API 密钥（服务端也可通过 `OPENAI_API_KEY` 等提供默认密钥） |

## HTTP API 与 Web UI

除探针（`/healthz`、`/readyz`）、首页（`/`）与静态资源（`/static/*`）外，`/api/*` 与 `/ui/*` 均受 Web 鉴权中间件保护，调用时通过 `Authorization: Bearer <token>`（以及多租户管理员场景下的 `X-Anyagent-Tenant`）指定身份与租户。

### 1. 健康探针与静态页面
- `GET /healthz`：存活探针，返回 `200 OK`（`{"status": "ok"}`）。
- `GET /readyz`：就绪探针；正常返回 `200 OK`，在 `Shutdown()` 优雅排空或总线关闭时返回 `503 Service Unavailable`。
- `GET /`：渲染内置三栏暗黑风格 htmx Web UI。
- `GET /static/*`：提供嵌入的静态资源（`app.js`、`app.css`、`htmx.min.js`）。

### 2. 能力发现与会话管理 (`/api/*`)
- `GET /api/capabilities`（可选查询参数 `?tenantID=...`）：查询当前可用工具列表、资源协议前缀与模型适配器清单。
- `POST /api/agents`：创建 Agent 会话，返回 `201 Created`（`id`, `tenantID`, `approvalMode`）。请求体支持 `tenantID`, `adapter`, `model`, `apiKey`, `baseURL`, `effort`, `role`, `style`, `workspace`, `maxTurns`, `approvalMode`。
- `GET /api/agents`：查询当前租户可见的会话摘要列表。
- `GET /api/agents/:id`：获取单个会话详情（配置、Token 预算 `budget`、创建时间、审计条数、`approvalMode`、`pendingApprovals`、`rememberedTools`、`routines`）。
- `PATCH /api/agents/:id`：动态更新审批模式（`{"approvalMode": "ask"}`），切换后新模式下可自动放行的挂起审批立即放行。
- `DELETE /api/agents/:id`：注销会话（`204 No Content`），拒绝并解除挂起审批，清理定时任务。
- `GET /api/agents/:id/messages`：获取会话历史消息（包含用户/助手文本、推理过程及工具调用与输出）。

### 3. 流式执行 (`/api/agents/:id/runs`)
- `POST /api/agents/:id/runs`：传入 `{"input": "..."}` 触发一轮 ReAct 执行周期，返回 `Content-Type: text/event-stream` 的 SSE 事件流。同一会话并发运行返回 `409 Conflict`，客户端断开即取消执行。
- 数据帧为 JSON 序列化的 `loop.Event`：
  - `turn`：新执行轮次开始。
  - `reasoning`：模型思考过程增量。
  - `text`：助手正文文本增量。
  - `tool_call`：发起工具调用（`callID`, `name`, `arguments`）。
  - `approval_required`：工具调用因审批模式暂停等待裁决（`callID`, `name`, `arguments`, `permission`）。
  - `approval_resolved`：挂起审批已有结论（`callID`, `name`, `approved`, `remember`）。
  - `tool_result`：工具执行回传结果。
  - `done`：执行周期结束，包含最终汇总文本。
  - `error`：周期异常终止，包含错误原因。

### 4. 工具审批 (`/api/agents/:id/approvals`)
- `GET /api/agents/:id/approvals`：查询当前挂起等待裁决的工具调用数组。
- `POST /api/agents/:id/approvals/:callID`：裁决挂起审批（`{"approved": true, "remember": true, "reason": "..."}`）；不占用运行锁，可在 `/runs` SSE 流进行中并发调用。

| 模式 | 自动放行 | 需要审批 |
| :--- | :--- | :--- |
| `yolo`（默认） | 全部工具 | 无 |
| `write` | 只读工具与 `write`/`edit` | `bash` 及自定义工具 |
| `read_only`（别名 `read only`、`read-only`、`readonly`） | 只读工具 | `write`/`edit`、`bash` 及自定义工具 |
| `ask` | 无 | 全部工具 |

只读工具包括 `read`、`glob`、`grep`、`expand_tool_result`；未声明权限的自定义工具按 `exec` 处理。

### 5. 定时任务 Routines (`/api/agents/:id/routines`)
- `GET /api/agents/:id/routines`：列出会话下的定时任务。
- `POST /api/agents/:id/routines`：创建定时任务（`{"title": "...", "prompt": "...", "intervalSec": 300}`），返回 `201 Created`。
- `DELETE /api/agents/:id/routines/:routineID`：删除并停止指定定时任务（`204 No Content`）。
- `POST /api/agents/:id/routines/:routineID/run`：立即手动触发一次定时任务并通过 SSE 流式返回 `loop.Event`。

### 6. htmx UI 局部渲染端点 (`/ui/*`)
内置 Web 前端通过以下 htmx 片段路由与控制面交互：
- `GET /ui/capabilities`：渲染能力清单面板。
- `GET /ui/agents` / `POST /ui/agents`：检索/渲染会话列表、创建会话。
- `GET /ui/agents/:id/inspector`：渲染右侧会话检查器（状态、预算、审批与定时任务）。
- `PATCH /ui/agents/:id` / `DELETE /ui/agents/:id`：更新审批模式或删除会话。
- `POST /ui/agents/:id/approvals/:callID`：在 UI 中提交工具审批裁决。
- `POST /ui/agents/:id/routines` / `DELETE /ui/agents/:id/routines/:routineID`：在 UI 中新增或删除定时任务。

## 项目结构

```text
├── cmd/
│   ├── anyagent/             # 控制面 HTTP/SSE 服务端、总线/沙箱/配置/快照编排入口
│   ├── anyagent-worker/      # 租户隔离 Worker 进程（承载 loop/ctxmgr/tools，支持远程/监听双模式）
│   ├── anyagent-node-agent/  # 节点特权 DaemonSet 代理（执行 runsc checkpoint/restore 与 SeaweedFS 同步）
│   └── tui/                  # 仅依赖标准库与 pkg/webproto 的终端交互式客户端
├── pkg/
│   ├── agent/                # 会话状态、Token 预算、1024 条循环审计环、prompts/ 模板与 skills/ 扫描
│   ├── ai/                   # 模型抽象与厂商适配器（api/ OpenAI Responses 流解析，adapter/ deepseek & openai）
│   ├── bus/                  # 多租户隔离 FIFO 异步事件总线与 Connect-gRPC 远程协议（buspb/）
│   ├── webproto/             # 控制面与 Worker 强类型 RPC 协议与 DTO（零执行运行时依赖）
│   ├── checkpoint/           # 异步快照协调服务与节点代理实现（nodeagent/）
│   ├── config/               # 基于 etcd + Viper 的租户动态配置监听
│   ├── ctxmgr/               # 不可变 Checkpoint 链与上下文装配（含轻量契约包 ctxmgr/event/）
│   ├── logs/                 # 基于 Zap 的结构化日志与 OTel 敏感负载分离导出
│   ├── loop/                 # 单会话 ReAct 执行循环驱动与 SSE 事件模型
│   ├── resource/             # <type>://<path> 统一资源注册表及 builtin/ 实现（file, agent, manifest, time）
│   ├── sandbox/              # Kubernetes agent-sandbox (gVisor) 租户编排、总线桥接与跨节点恢复
│   ├── telemetry/            # OpenTelemetry W3C 链路透传与 OTLP Trace/Metric/Log 初始化
│   ├── tools/                # 工具注册表、异步执行器、审批门禁、超大结果存储及 meta/ 内置工具
│   ├── web/                  # 基于 Gin 的控制面 REST/SSE/htmx 服务端、鉴权与治理中间件
│   └── worker/               # 租户执行面服务（会话、审批、定时任务与工作区边界隔离）
├── frontend/                 # //go:embed 零构建 htmx Web UI（templates/、static/、tests/）
├── deploy/
│   ├── k8s/                  # Kubernetes RuntimeClass (gVisor)、agent-sandbox 与控制面/SeaweedFS 清单
│   └── grafana/              # Grafana 预置看板与 provisioning 配置
├── scripts/
│   ├── smoke.sh / smoke/     # 离线端到端冒烟测试（内置 Mock Responses API，无需外部密钥）
│   └── e2e_deepseek.sh       # 基于真实 DeepSeek API 的全链路验证脚本（scripts/e2e_deepseek/）
├── docker-compose.dev.yml    # 本地开发栈编排（etcd + SeaweedFS + Grafana otel-lgtm + anyagent）
└── Dockerfile                # 多阶段镜像构建（打包 anyagent、anyagent-worker、anyagent-node-agent 三个服务端二进制）
```

## 测试与验证

```bash
# 全量 Go 单元测试与竞态检测（离线运行，无需外部 etcd/SeaweedFS）
go test ./...
go test -race ./...

# 前端 htmx/app.js 轻量 DOM 单元测试（Node 内置 test runner）
node --test frontend/tests/app.test.mjs

# 本地离线端到端冒烟测试（Mock Responses API + 真实 HTTP/SSE + 内置 read 工具）
./scripts/smoke.sh

# 真实 DeepSeek API 全链路端到端验证
export DEEPSEEK_API_KEY="your-deepseek-api-key"
./scripts/e2e_deepseek.sh
```
