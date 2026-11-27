# anyagent

anyagent 是一个基于 Go 语言实现的事件驱动型自主智能体（Agent）服务。系统基于进程内发布/订阅事件总线驱动 ReAct 执行循环，采用不可变 Checkpoint 链管理模型上下文与状态压缩，内置文件与命令执行工具，提供多租户隔离与基于 etcd 的动态配置，支持通过 HTTP REST / SSE 接口和终端客户端（TUI）进行交互。

## 核心设计

### 1. 异步事件总线 (`pkg/bus`)
- **租户物理隔离**：通过 `bus.Manager` 为每个租户维护独立的事件总线实例。
- **严格串行分发**：单租户内部按 `AgentID` 建立串行 FIFO 队列，同一 Agent 的事件严格保序；不同 Agent 之间并行处理。
- **非阻塞发布**：发布者分配单调递增序列号（`Seq`）与追踪标识（`TraceID`）后即刻入队，由 Worker 协程异步调用处理函数。单个订阅者的执行异常不会阻塞或影响其他订阅者。

### 2. 状态链与上下文管理 (`pkg/ctxmgr`)
- **不可变 Checkpoint 链**：会话历史记录为单向链表结构。每次状态更新均由前驱 Checkpoint 衍生出新节点，避免全局深拷贝。
- **上下文压缩（Compression）**：支持在 Token 预算超限或显式触发时通过移动 `Head` 标记截断模型可见窗口，同时完整保留底层的全量历史记录。
- **状态注入**：在每轮模型推理前，自动组装并注入当前系统时间、工作目录、执行轮次及未决异步工具调用的状态提示词（`<system_reminder>`）。
- **异步结果合并**：在模型推理期间到达的异步工具执行结果暂存入队列，待当前轮次的助手消息落库后再有序追加，防止破坏上下文顺序。

### 3. ReAct 执行循环 (`pkg/loop`)
- **执行周期**：单次用户输入触发一个完整的执行周期。每轮循环依次完成上下文装配（`ctxmgr.assemble`）、流式模型调用（`ai.GenerateStream`）、工具调用分发与执行，直到模型返回无工具调用的最终文本。
- **轮次控制**：受单次最大轮次（`MaxTurns`，默认 8）限制。若存在尚未完成的异步工具调用，在接收到完成通知后会自动扩展执行轮次。
- **事件流派发**：执行期间通过 `loop.Event` 实时向观察者推送增量文本、思考推理过程（reasoning delta）及工具调用结果。

### 4. 模型适配层 (`pkg/ai`)
- 对接 OpenAI Responses API 协议标准，统一抽象 `Generate` 与 `GenerateStream` 接口。
- 内置 `deepseek` 与 `openai` 适配器，支持文本内容与思考过程的实时流式解析。

### 5. 租户配置中心 (`pkg/config`)
- 每个租户的配置以单个 JSON 文档形式存储于 etcd（路径：`{Prefix}/{tenantID}`）。
- 基于 Viper 远程 Provider 轮询监听配置更新，配置加载或发生变更时自动向对应租户的事件总线发布通知。

## 内置工具 (`pkg/tools/meta`)

系统内置一组核心工具，用于文件操作与系统命令执行：

| 工具名称 | 功能说明 | 核心参数 |
| :--- | :--- | :--- |
| `bash` | 执行 Shell 命令并返回标准输出与标准错误合并内容 | `command`（命令内容）、`cwd`（工作目录）、`timeout`（超时时间，默认 60s，最大 3600s） |
| `read` | 读取文件文本内容或列出目录条目 | `path`（路径）、`offset`/`limit`（行号范围分片）、`recursive`/`depth`（目录递归）、`hidden`（包含隐藏文件） |
| `write` | 创建新文件或覆盖写入文件内容 | `path`（文件路径）、`content`（写入内容） |
| `edit` | 基于精确字符串匹配执行文件局部替换 | `path`（文件路径）、`old`（待替换文本，须唯一）、`new`（新文本）、`all`（是否替换全部出现位置） |
| `glob` | 根据通配符模式匹配文件路径 | `pattern`（匹配模式）、`path`（基准路径） |
| `grep` | 基于正则表达式在文件中检索内容 | `pattern`（正则表达式）、`path`（搜索路径）、`case`（区分大小写） |
| `expand_tool_result` | 分页读取被截断的超长工具输出结果 | `call_id`（截断存根中的调用 ID）、`offset`（字节偏移量）、`limit`（分页大小，默认 4096） |

## 环境要求

- **Go**：1.27 及以上版本
- **etcd**：v3.5+（多租户配置管理；若无需动态配置，默认单机运行亦可）
- **Docker / Docker Compose**（可选，用于本地容器化部署）

## 快速开始

### 1. 本地直接运行

启动 anyagent HTTP 服务端：

```bash
# 启动后台服务（默认监听 :8080）
go run ./cmd/anyagent
```

在另一终端启动交互式 TUI 客户端：

```bash
# 配置 API 密钥与模型参数并启动 TUI
export DEEPSEEK_API_KEY="your-deepseek-api-key"
export ANYAGENT_ADAPTER="deepseek"
export ANYAGENT_MODEL="deepseek-flash"

go run ./cmd/tui
```

在 TUI 会话中，直接输入指令即可与 Agent 交互：
- `/agent`：输出当前会话 ID
- `/quit`：退出会话

### 2. 使用 Docker Compose 部署开发栈

项目提供了包含 etcd、PostgreSQL 及 anyagent 服务的本地开发容器编排：

```bash
docker compose -f docker-compose.dev.yml up --build
```

服务启动后，各个组件映射端口如下：
- `anyagent`: `127.0.0.1:8080`
- `etcd`: `127.0.0.1:2379`
- `PostgreSQL`: `127.0.0.1:15432`

## 环境变量

### 服务端配置 (`cmd/anyagent`)

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ANYAGENT_ADDR` | `:8080` | HTTP 服务监听地址 |
| `ANYAGENT_ETCD_ENDPOINTS` | `localhost:2379` | etcd 客户端连接节点，多节点以逗号分隔 |
| `ANYAGENT_ETCD_PREFIX` | `/anyagent/config` | etcd 租户配置存储键前缀 |
| `ANYAGENT_ETCD_INTERVAL` | `5s` | 配置变更轮询间隔 |

### 客户端配置 (`cmd/tui`)

| 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `ANYAGENT_URL` | `http://127.0.0.1:8080` | anyagent 后端服务的访问根地址 |
| `ANYAGENT_ADAPTER` | `deepseek` | 使用的模型适配器标识（`deepseek` / `openai`） |
| `ANYAGENT_MODEL` | `deepseek-flash` | 请求的模型名称 |
| `ANYAGENT_APPROVAL_MODE` | `yolo` | 会话的工具审批模式（`yolo` / `write` / `read_only` / `ask`）；后端挂起工具调用时终端打印审批卡片：`y`/`n` 裁决本次，`a`/`d` 另按工具名记住结论，行内其余文字作为拒绝原因 |
| `DEEPSEEK_API_KEY` | - | DeepSeek API 密钥 |
| `OPENAI_API_KEY` | - | OpenAI API 密钥 |

## HTTP API

服务端提供基于 Gin 的 RESTful 与 SSE 接口。

### 1. 创建 Agent 会话
- **路径**：`POST /api/agents`
- **请求体**（JSON）：
  ```json
  {
    "tenantID": "default",
    "adapter": "deepseek",
    "model": "deepseek-flash",
    "apiKey": "sk-...",
    "baseURL": "",
    "effort": "medium",
    "role": "software-engineer",
    "style": "concise",
    "workspace": "/path/to/project",
    "maxTurns": 8,
    "approvalMode": "yolo"
  }
  ```
  `approvalMode` 可选，默认 `yolo`；取值与语义见[工具审批模式](#工具审批模式)。
- **响应**（`201 Created`）：
  ```json
  {
    "id": "agt-3b98c7619a824def",
    "tenantID": "default",
    "approvalMode": "yolo"
  }
  ```

### 2. 查询会话列表
- **路径**：`GET /api/agents`
- **响应**（`200 OK`）：
  ```json
  [
    {
      "id": "agt-3b98c7619a824def",
      "tenantID": "default",
      "adapter": "deepseek",
      "model": "deepseek-flash",
      "approvalMode": "yolo"
    }
  ]
  ```

### 3. 获取单个会话状态
- **路径**：`GET /api/agents/:id`
- **响应**（`200 OK`）：包含会话配置、Token 消耗预算、创建时间与审计条目数，以及审批状态：`approvalMode`（当前审批模式）、`pendingApprovals`（等待审批的工具调用）、`rememberedTools`（已记忆的工具审批结论）。

### 4. 更新审批模式
- **路径**：`PATCH /api/agents/:id`
- **请求体**（JSON）：`{"approvalMode": "ask"}`
- **响应**（`200 OK`）：`{"id": "agt-…", "approvalMode": "ask"}`；未知模式返回 `400 Bad Request`。切换后，新模式下可自动放行的挂起调用会立即放行。

### 5. 注销会话
- **路径**：`DELETE /api/agents/:id`
- **响应**：`204 No Content`。挂起的工具审批会被拒绝并解除阻塞；如果该租户下无其它活跃会话，将同步释放对应的事件总线资源。

### 6. 执行会话并获取流式响应
- **路径**：`POST /api/agents/:id/runs`
- **说明**：同一会话同一时刻仅允许运行一个执行周期，并发调用将返回 `409 Conflict`。客户端断开连接会触发上下文取消。
- **请求体**（JSON）：
  ```json
  {
    "input": "检查当前项目目录结构并阅读 go.mod 文件"
  }
  ```
- **响应格式**：`Content-Type: text/event-stream`，数据行包含 JSON 序列化的 `loop.Event` 对象：
  - `turn`：新执行轮次开始，包含当前轮次序号。
  - `reasoning`：模型的思考过程增量内容。
  - `text`：助手输出的正文文本增量内容。
  - `tool_call`：模型发起工具调用（包含 `callID`, `name`, `arguments`）。
  - `approval_required`：工具调用因审批模式暂停，等待裁决（包含 `callID`, `name`, `arguments`, `permission`）。
  - `approval_resolved`：挂起的审批已有结论（包含 `callID`, `name`, `approved`, `remember`）。
  - `tool_result`：工具执行完成的回传结果。
  - `done`：整个执行周期结束，包含最终汇总文本。
  - `error`：周期异常终止，包含错误原因。

### 7. 工具审批
- **查询挂起审批**：`GET /api/agents/:id/approvals`
  - **响应**（`200 OK`）：等待审批的工具调用数组（`callID`, `name`, `arguments`, `permission`, `createdAt`），无挂起时为 `[]`。
- **裁决挂起审批**：`POST /api/agents/:id/approvals/:callID`
  - **请求体**（JSON）：
    ```json
    {
      "approved": true,
      "remember": true,
      "reason": "拒绝时回传给模型的说明（可选）"
    }
    ```
  - `approved` 必填；`remember: true` 将结论按工具名记入会话，后续同工具调用不再询问；拒绝时工具不执行，`reason` 随错误结果回传模型，执行循环继续。
  - **响应**（`200 OK`）：裁决结果对象；`callID` 不存在或已裁决返回 `404 Not Found`，缺少 `approved` 返回 `400 Bad Request`。
  - 该接口不占用会话运行锁，可在 `/runs` 流式响应进行期间调用。

### 工具审批模式

| 模式 | 自动放行 | 需要审批 |
| :--- | :--- | :--- |
| `yolo`（默认） | 全部工具 | 无 |
| `write` | 只读工具与 `write`/`edit` | `bash` 及自定义工具 |
| `read_only`（别名 `read only`、`read-only`、`readonly`） | 只读工具 | `write`/`edit`、`bash` 及自定义工具 |
| `ask` | 无 | 全部工具 |

- 只读工具：`read`、`glob`、`grep`、`expand_tool_result`；未声明权限的自定义工具按 `exec` 处理。
- 审批门禁位于参数校验之后、工具执行（含 `async: true` 后台派发）之前；被拒绝的调用以 `error:` 工具结果回传模型。

## 项目结构

```text
├── cmd/
│   ├── anyagent/         # HTTP 服务端主入口
│   └── tui/              # 终端交互式命令行客户端
├── pkg/
│   ├── agent/            # 会话上下文状态、提示词嵌入与技能管理
│   │   ├── prompts/      # 提示词模板（系统级、用户级、动态注入）
│   │   └── skills/       # 工作区项目规范（AGENTS.md）与技能定义扫描
│   ├── ai/               # 模型抽象层与厂商适配器
│   │   ├── adapter/      # DeepSeek / OpenAI 适配实现
│   │   └── api/          # OpenAI Responses API 协议封装与流解析
│   ├── bus/              # 多租户物理隔离的异步事件总线
│   ├── config/           # 基于 etcd 的租户动态配置管理
│   ├── ctxmgr/           # 不可变 Checkpoint 链与上下文装配管理
│   ├── logs/             # 基于 Zap 的结构化日志支持
│   ├── loop/             # 单会话 ReAct 执行循环驱动
│   ├── tools/            # 工具执行器与注册表
│   │   └── meta/         # 内置核心工具实现（bash, read, write, edit, glob, grep 等）
│   └── web/              # 基于 Gin 的 HTTP REST 与 SSE 服务端
├── scripts/
│   ├── smoke.sh          # 本地轻量端到端冒烟测试（无需外部 API Key）
│   └── e2e_deepseek.sh   # 基于真实 DeepSeek API 的全链路验证脚本
├── docker-compose.dev.yml# 本地开发环境编排（etcd + PostgreSQL + anyagent）
└── Dockerfile            # anyagent 多阶段容器镜像构建定义
```

## 测试与验证

### 单元测试

运行代码仓库中的全部单元测试：

```bash
go test ./pkg/...
```

### 冒烟测试（本地自测）

使用内置 Mock Responses API 验证服务启动、REST 接口创建、工具调用（`read`）到 SSE 流式响应的完整周期：

```bash
./scripts/smoke.sh
```

### 端到端测试（基于真实模型）

配置有效 API 密钥后，验证与真实模型服务及本地文件系统的完整交互：

```bash
export DEEPSEEK_API_KEY="your-deepseek-api-key"
./scripts/e2e_deepseek.sh
```
