# PyFlink 上的四个独立 AI Demo

[English](README.en.md) | 简体中文

四个可以单独阅读、单独运行的 PyFlink 作业：翻译、多轮聊天、工单分流和异常告警诊断。
每个作业自己定义示例数据、业务状态、LangGraph / LangChain 流程、Flink 算子和拓扑。
默认从 Python list 读取，用 Flink `print()` 输出 JSON，读完后退出。

所有作业默认使用 `FlinkStateSaver`，也都支持 `InMemorySaver` 和官方 `PostgresSaver`。
模型统一从项目根目录 `.env` 配置，不依赖 Flink Agents。

## 安装与运行

需要 Python 3.11、[uv](https://docs.astral.sh/uv/) 和 Java。本项目本地验证使用 Java 21。
依赖版本由 `pyproject.toml` 和 `uv.lock` 固定。

```bash
uv python install 3.11
uv sync --locked
```

首次使用时复制配置文件；已有 `.env` 时直接编辑，保留原配置：

```bash
cp .env.example .env
```

填写自己的模型信息：

```dotenv
OPENAI_API_KEY=你的密钥
OPENAI_BASE_URL=你的OpenAI兼容接口地址
OPENAI_MODEL=你的模型名称
LLM_TIMEOUT_SECONDS=60
LLM_MAX_TOKENS=4096
LLM_MAX_ATTEMPTS=2

CHECKPOINTER=flink
PARALLELISM=1
STATE_NAMESPACE=
```

前三个作业要求模型能按提示返回 JSON；告警诊断还要求支持 tool calling，
包括 `ToolStrategy` 用于结构化诊断结果的工具。

在项目根目录分别运行：

```bash
uv run python -m jobs.translation
uv run python -m jobs.chat
uv run python -m jobs.ticket_triage
uv run python -m jobs.alert_diagnosis
```

默认运行本地 PyFlink MiniCluster，不需要另外部署 Flink。
`print()` 输出可能带有子任务编号，例如 `2> {"id": ...}`；并行任务之间不保证输出顺序。

## 作业结构

```text
jobs/
├── translation.py          # 数据、State、翻译图、算子、main
├── chat.py                 # 数据、State、会话图、算子、main
├── ticket_triage.py        # 数据、State、工单图、算子、main
└── alert_diagnosis/
    ├── __main__.py         # 指标 list、Flink 拓扑、诊断算子
    ├── windows.py          # 指标校验、事件时间窗口、告警阈值
    ├── agent.py            # LangChain 工具调用与证据校验
    └── tools.py            # 模拟日志、发布记录、排障手册
common/
├── config.py               # .env、命令行配置、传给 worker 的设置
├── llm.py                  # OpenAI 与 LangChain 模型客户端
└── checkpointers.py        # 三种 saver 的创建、调用适配和资源关闭
scripts/
├── init_postgres.py
└── smoke_live.py
```

`jobs` 和 `common` 作为 Python 包安装。没有统一 runner、通用业务 operator 或按作业名分支的图工厂。
每个作业的提示词和响应 schema 都留在该作业内。只有配置、客户端和 saver 接入代码共用。

| 作业 | Flink 拓扑 | 状态 key | 主要内容 |
| --- | --- | --- | --- |
| 翻译 | list → key_by → 翻译图 → print | 翻译事件 ID | 结构化输出、非空译文检查、有限重试 |
| 聊天 | list → key_by → 会话图 → print | session_id | alice / bob 会话隔离、最近 10 轮历史 |
| 工单 | list → key_by → 工单图 → print | 工单 ID | 分类、条件路由、本地知识库、回复或转人工 |
| 告警 | list → service 窗口 → 告警 → key_by → Agent → print | 告警 ID | 窗口聚合、按需调用工具、证据校验 |

修改各入口的 `EXAMPLES` list 即可换输入，修改各自的 `main()` 即可调整拓扑。
默认 saver 需要 Flink keyed runtime context，所以执行图的算子都位于 `key_by()` 后。
翻译、工单和告警也保存图执行状态，不跨独立业务 ID 共享上下文。

## 三种状态后端

四个作业都接受相同的后端选项：

```bash
uv run python -m jobs.translation --checkpointer flink
uv run python -m jobs.chat --checkpointer memory
uv run --extra postgres python -m jobs.ticket_triage --checkpointer postgres
uv run python -m jobs.alert_diagnosis --checkpointer memory
```

也可以修改 `.env` 中的 `CHECKPOINTER`。`memory` 对应官方 `InMemorySaver`。

| 后端 | 保存位置 | 生命周期与边界 |
| --- | --- | --- |
| `flink`，默认 | Flink managed keyed state | 随 Flink checkpoint 保存与回滚；不能脱离对应 Flink 状态单独读取 |
| `memory` | 当前 Python worker 的内存 | 同一运行中按 thread 隔离；重启、恢复或扩缩容不会恢复这份会话历史 |
| `postgres` | PostgreSQL | 通过稳定 thread ID 跨连接、跨运行读取；不与 Flink checkpoint 原子提交 |

`common/checkpointers.py` 不包含业务逻辑。每个算子在 `open()` 中创建客户端和 saver，
将 `checkpoint.saver` 传给 `compile()` 或 `create_agent()`，再按自己的 key 调用：

```python
state = self.checkpoint.invoke(
    self.graph,
    graph_input(event),
    thread_id=self.settings.thread_id("chat", ctx.get_current_key()),
)
```

Flink 后端内部使用 `FlinkStateSaver.from_runtime_context()` 和 `saver.invoke()`，
通过包提供的线程调度访问托管状态；其他后端直接同步调用图。
Flink saver 成功调用后只保留最新可恢复图 checkpoint 及其依赖，不保留完整时间旅行历史。

### PostgreSQL 初始化

```bash
uv sync --locked --extra postgres
docker compose up -d --wait postgres
```

在 `.env` 中配置连接串。仓库提供的本机容器默认使用：

```dotenv
POSTGRES_URI=postgresql://langgraph:local-demo-only@localhost:54329/langgraph
```

先初始化一次表结构，再运行任意作业：

```bash
uv run --extra postgres python -m scripts.init_postgres
uv run --extra postgres python -m jobs.chat --checkpointer postgres --state-namespace chat-demo
```

初始化脚本调用官方 `PostgresSaver.setup()`，worker 不执行表结构迁移。
每个 worker 独立创建和关闭数据库连接。停止示例数据库且保留数据：

```bash
docker compose stop postgres
```

thread ID 由 `[state_namespace, job, business_key]` 组成。
默认每次生成新的 namespace，并在启动时打印；可以通过 `.env` 的 `STATE_NAMESPACE`
或 `--state-namespace` 固定它。在 PostgreSQL 模式下，重复使用 namespace 和 session ID
会继续原会话。重新运行完整示例 list 也会再次追加其中的对话，没有输入去重。
同一 thread 应只有一个作业实例写入。

## 配置规则

优先级：**对应命令行参数 > 进程环境变量 > 项目根目录 `.env` > 默认值**。
模型参数读取 `OPENAI_API_KEY`、`OPENAI_BASE_URL`、`OPENAI_MODEL`、`LLM_TIMEOUT_SECONDS`
和 `LLM_MAX_TOKENS`。`OPENAI_API_KEY` 必填；其余默认值见 `.env.example` 和 `common/config.py`。

`.env` 使用项目源码位置定位，不依赖当前工作目录，已有环境变量不会被覆盖。
设置在提交端读取后显式传给 Python worker，客户端在 worker 的 `open()` 中创建。
本地 `.env` 已在 `.gitignore` 中排除。远程部署时需要安装或分发 `jobs`、`common` 包及其依赖，
并在提交环境配置模型和数据库参数；worker 无需访问提交机的 `.env` 路径。

| 通用参数 | 环境变量 | 默认值 |
| --- | --- | --- |
| `--checkpointer` | `CHECKPOINTER` | `flink` |
| `--parallelism` | `PARALLELISM` | `1` |
| `--max-attempts` | `LLM_MAX_ATTEMPTS` | `2`，范围 1～10 |
| `--state-namespace` | `STATE_NAMESPACE` | 每次运行新生成 |

各作业支持 `--help`。告警另支持 `--window-seconds`（60）、`--watermark-delay-ms`（2000）、
`--error-rate-threshold`（0.1）和 `--min-requests`（100）。

## 告警诊断说明

输入为指标增量，每条只计入其 `timestamp_ms` 对应的窗口。默认按 service 做 60 秒事件时间滚动窗口，
当总请求数至少 100 且 `sum(errors) / sum(requests) >= 0.1` 时触发调查。
有界 list 结束时会关闭剩余窗口；正常窗口不调用模型、不输出诊断。无效或迟到指标打印错误结果。

Agent 自己决定调用日志、发布记录和排障手册的顺序，工具数据是只读模拟数据。
默认 payment 和 search 有可用证据，inventory 缺少日志，需要人工处理；catalog 正常，不触发调查。
模拟证据时间为 **2026-12-03 02:00–02:01 UTC（北京时间 10:00–10:01）**。
更改指标的服务或时间时，需要同步修改 `tools.py` 的模拟证据。

每条诊断打印 `alert`、`diagnosis`、实际 `tool_calls`、`status`、`error` 和实际模型调用次数 `attempts`。
模型最多 8 轮调用，每轮最多 `--max-attempts` 次尝试。
引用的证据 ID 必须来自实际工具结果，并包含当前窗口日志；缺少证据或要求人工介入时结果为 failure。
证据校验不代表根因已被独立确认。每次调查清空旧消息，窗口聚合状态由 Flink 自己管理。

## 测试

离线测试使用确定性模型或本地 OpenAI 协议模拟 HTTP 服务，不调用真实模型、不需要真实 API key：

```bash
uv run pytest -q -m 'not integration and not postgres'
uv run ruff check common jobs scripts tests
uv run ruff format --check common jobs scripts tests
```

真实 MiniCluster 集成测试验证四个入口的 list → print、会话隔离和告警窗口：

```bash
uv run pytest -q -m 'integration and not postgres'
```

用专门的测试数据库验证三种 saver，包括 PostgreSQL 跨连接持久化和全部 12 种作业 / 后端组合：

```bash
TEST_POSTGRES_URI='postgresql://langgraph:local-demo-only@localhost:54329/langgraph' \
  uv run --extra postgres pytest -q
```

未设置 `TEST_POSTGRES_URI` 时，PostgreSQL 测试自动跳过，不读取真实 `.env` 中的数据库连接。
测试会向指定数据库创建 saver 表并写入独立随机 namespace 的数据，请使用测试数据库。

需要用 `.env` 中的真实模型做手动冒烟测试时，可运行下面的可选命令（会消耗模型额度）：

```bash
uv run python -m scripts.smoke_live
uv run --extra postgres python -m scripts.smoke_live --checkpointer postgres
```

## 简化后的边界

此版本去掉旧的统一 CLI、文件 Source/FileSink、双 sink、目录监听、通用去重、TTL 和恢复参数。
旧 `lg4flink` 命令及 `jobs/01_*.py` 等入口已替换为上述模块入口；旧 checkpoint 不作为迁移兼容目标。

Flink 模式开启每秒 checkpoint，但 `print()` 不是事务 sink，模型 HTTP 请求也不具备 exactly-once 保证。
此版本不提供 checkpoint 恢复入口；PostgreSQL 模式也不再提供用于协调 Flink 回滚的外部恢复游标。
如需生产级恢复，需要另行设计稳定 source、算子 UID、checkpoint 存储和外部状态一致性。
