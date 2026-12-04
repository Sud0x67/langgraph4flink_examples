# 在 PyFlink 上运行 LangGraph 与 LangChain 的示例

[English](README.en.md) | 简体中文

四个在 PyFlink Python 算子中运行现有 AI 框架的示例：LangGraph 字符串翻译、多轮会话、
工单处理，以及使用 LangChain `create_agent` 自主调用工具的实时异常告警诊断。
Flink 负责流处理与托管状态，Agent 的模型、工具与编排复用现有框架；不依赖 Flink Agents。

```mermaid
flowchart LR
    A[文件 Source] --> B[解析输入与 key_by]
    B --> C[KeyedProcessFunction 中执行 LangGraph / LangChain]
    C -->|成功| D[sink1]
    C -->|失败或人工处理| E[Side Output → sink2]
```

模型调用使用 OpenAI Chat Completions 协议。LangGraph checkpointer 默认使用 Flink 托管状态，
通过 [lg-flink-state-saver](https://pypi.org/project/lg-flink-state-saver/) 实现，
也支持官方 PostgreSQL `PostgresSaver`。本地运行会启动 PyFlink 自带的 MiniCluster 和 Python worker。

## 快速开始

需要 [uv](https://docs.astral.sh/uv/) 和可用的 Java 环境。本项目使用 Python 3.11，
固定 lg-flink-state-saver 0.3.0、PyFlink 2.2.1、LangGraph 1.2.25、LangChain 1.5.2
和 langchain-openai 1.8.5，
完整依赖见 [pyproject.toml](pyproject.toml) 和 [uv.lock](uv.lock)。
本地验证使用 Java 21；首次安装会下载 Flink JVM 依赖。

```bash
uv python install 3.11
uv sync
```

也可以在 Python 3.11 虚拟环境中通过 pip 安装项目及其依赖：

```bash
pip install -e .
```

项目依赖已固定 `lg-flink-state-saver[flink,agent]==0.3.0`，`uv sync` 和上述命令会自动安装。
在已有兼容 PyFlink / Agent 环境中单独升级该包时，可以使用：

```bash
pip install -U 'lg-flink-state-saver[flink,agent]==0.3.0'
```

使用 uv 管理本项目时，通过 `uv sync --locked` 安装锁定版本。

首次运行时，将 [.env.example](.env.example) 复制为项目根目录的 `.env`，自行填写配置。
已有 `.env` 时直接编辑该文件。

```dotenv
OPENAI_API_KEY=填写你自己的API_KEY
OPENAI_BASE_URL=填写OpenAI兼容的endpoint
OPENAI_MODEL=你的模型
```

作业入口及辅助脚本自动加载项目根目录的 `.env`，已有环境变量优先。

```bash
uv run lg4flink translation
uv run lg4flink chat
uv run lg4flink triage
uv run lg4flink diagnosis
```

也可以通过各自的示例文件启动：

```bash
uv run python jobs/01_translation.py
uv run python jobs/02_chat.py
uv run python jobs/03_ticket_triage.py
uv run python jobs/04_alert_diagnosis.py
```

默认读取 `data/<作业名>.jsonl`，结果写入 `output/<作业名>/<run_id>/`。
运行时会打印 `run_id` 和实际输出路径。文件读完后作业退出，执行模式为 STREAMING，开启 Flink checkpoint。

## 四个示例

| 作业 | Flink key | LangGraph 流程 | sink1 | sink2 |
| --- | --- | --- | --- | --- |
| `translation` | 事件 `id` | 翻译、结构校验、有限重试 | 翻译成功 | 模型调用失败、拒绝、空译文、输出结构错误、无效输入 |
| `chat` | `session_id` | 读取会话历史、生成回答、更新历史 | 回答成功 | 模型调用失败、无效输入 |
| `triage` | 工单 `id` | 分类、条件路由、知识库查询、生成回复 | 账单或技术问题的回复 | 其他类别转人工、模型调用失败、无效输入 |
| `diagnosis` | 服务 / 告警 ID | Agent 工具诊断 | 有证据的诊断 | 人工处理或错误 |

翻译结果必须通过 Pydantic 校验，且 `success=true`、译文非空才进入 sink1。
这代表模型声明和结构校验通过，不包含独立的翻译质量评分。

会话示例保留最近 10 轮消息。默认数据中 alice、bob 交替发言，分别记住“小明”和“小红”。
工单示例的 `lookup_tool` 节点读取 [graphs.py](src/lg4flink/graphs.py) 中的本地知识库，
可在节点中接入 HTTP、数据库等外部服务。

前三份默认数据都包含一条空输入；工单数据还包含一条需要人工处理的问题。
告警数据含一条无效指标和一个缺少日志的服务。模型正常响应并遵循证据要求时，预期输出如下
（真实模型的工具选择与诊断结果可能不同）：

| 作业 | sink1 条数 | sink2 条数 |
| --- | ---: | ---: |
| translation | 3 | 1 |
| chat | 4 | 1 |
| triage | 2 | 2 |
| diagnosis | 2 | 2 |

## 实时异常告警诊断：LangChain + Flink

```mermaid
flowchart LR
    A[JSONL 指标流] --> B[校验 / 分配事件时间与 watermark]
    B --> C[按 service 做滚动窗口聚合]
    C --> D{请求量与错误率达到阈值?}
    D -->|是| E[LangChain create_agent]
    E <--> F[发布记录 / 错误日志 / 排障手册工具]
    E --> G[诊断与实际工具轨迹 → sink1]
    E --> H[信息不足或模型失败 → sink2]
    B --> I[无效或迟到指标 → sink2]
```

```bash
uv run lg4flink diagnosis --parallelism 2
# 等价的独立作业入口
uv run python jobs/04_alert_diagnosis.py --window-seconds 60 \
  --error-rate-threshold 0.1 --min-requests 100
```

模型及 OpenAI 兼容 endpoint 必须支持 **tool calling**，包括 `ToolStrategy` 使用的结构化结果工具。
本示例不要求 provider 原生 JSON Schema 输出。沿用同一份 `.env`。

输入是指标计数增量，每条只计入其 `timestamp_ms` 所属的一个窗口；不是累计计数器：

```json
{"id":"p1","service":"payment","timestamp_ms":1796263210000,"requests":100,"errors":20}
```

默认按事件时间做 60 秒滚动窗口，允许 2 秒乱序。窗口关闭后，只有总请求量至少 100、
`sum(errors) / sum(requests) >= 0.1` 的窗口触发 Agent，正常窗口不输出，也不调用模型。
同一服务、同一窗口生成一个稳定告警 ID：`service:window_start_ms:window_end_ms`。
原始指标没有按 `id` 去重；上游应提供不重复的增量，重复样本会再次计入统计。

工具位于 [diagnosis_tools.py](src/lg4flink/diagnosis_tools.py)，使用只读的本地模拟数据：

| 工具 | 功能 |
| --- | --- |
| `query_error_logs` | 查询当前服务、当前告警窗口内的错误日志 |
| `get_recent_deployments` | 查询当前服务从窗口开始前一小时到窗口结束的发布记录 |
| `search_runbook` | 根据 Agent 提供的关键词检索排障手册 |

前两个工具通过 LangChain `ToolRuntime` 获取当前告警上下文，模型无需自行填写服务和时间范围。
工具调用顺序由模型根据观察结果决定，没有手写“查日志 → 查发布 → 查手册”的固定边。
例如 payment 的连接池超时可以引出发布配置调查，search 的上游超时可以引出依赖服务排查。
默认 catalog 指标正常，不触发诊断；inventory 没有日志，应转人工。
模拟证据对应 **2026-12-03 02:00–02:01 UTC（北京时间 10:00–10:01）**；
使用其他服务或时间的数据时，应同时替换工具数据，或接入实际日志、发布与知识库服务。

输出 `result` 包含 `alert`、结构化 `diagnosis` 和 `tool_calls`。
每条工具轨迹记录调用 ID、名称、参数、返回内容与状态；`attempts` 记录实际模型调用次数，包含重试。
诊断必须引用真实工具结果中的证据 ID，且至少包含一条本窗口日志；
无证据、引用不存在的 ID 或 `needs_human=true` 时进入 sink2。
证据 ID 校验不代表根因已被独立验证，诊断仍是模型给出的可能原因。
模型最多完成 8 轮调用，每轮最多 `--max-attempts` 次尝试；超限、API 失败和无效结果进入 sink2。

[diagnosis.py](src/lg4flink/diagnosis.py) 的 `build_diagnosis_agent(model, checkpointer=None)`
可脱离 Flink 使用：向 `agent.invoke()` 传入包含告警 JSON 的 user message、
`context={"alert": alert}` 和 `config={"recursion_limit": 64}` 即可。
Flink 内直接将包提供的 `FlinkStateSaver` 或官方 `PostgresSaver` 传给 `create_agent`，
复用算子的 thread ID、去重、TTL 和双 sink；PostgreSQL backend 另使用 Flink 恢复游标。
Agent 按告警 ID 隔离，每次调查清空消息上下文；窗口聚合状态由 Flink 自身管理。

持续读取新增文件时：

```bash
mkdir -p /tmp/diagnosis-inbox
uv run lg4flink diagnosis --input /tmp/diagnosis-inbox \
  --monitor-interval-ms 1000 --run-id diagnosis-demo \
  --checkpoint-dir /tmp/diagnosis-checkpoints
```

在目录外写好文件再原子移动进去。持续模式下，watermark 需要后续更大事件时间的指标推进，
超过窗口末尾才输出结果；停止输入不会按墙钟自动关闭最后一个事件时间窗口。
闲置分区 5 秒后不再阻塞其他活跃分区，但所有分区闲置也不会自动推进时间。
有界读取会在输入结束时关闭剩余窗口。迟于已关闭窗口的样本进入 sink2，错误为 `late_metric`，
不重新触发告警。恢复时还应保持窗口、watermark 和阈值参数一致。

## 输入与输出

支持文件或目录输入。JSONL 文件每行一个事件，例如：

```jsonl
{"id":"t1","text":"Hello, world!","target_language":"Chinese"}
{"id":"c1","session_id":"alice","text":"你好，我叫小明。"}
{"id":"s1","text":"我的订单需要退款，订单号 A123。"}
```

翻译和工单也支持普通文本文件，每行一条字符串。缺少 `id` 时，使用整行 SHA-256 的前 24 位作为 ID。
聊天输入必须提供 `session_id`。独立业务事件应提供不同的稳定 ID；同一会话的输入应按业务顺序进入 source，
多个文件之间不保证顺序。

```bash
uv run lg4flink translation \
  --input /absolute/path/input.txt \
  --output /absolute/path/results \
  --parallelism 2
```

两个 sink 均使用 Flink FileSink，输出为 JSONL：

```text
<output>/
├── sink1/<时间桶>/part-*.jsonl
└── sink2/<时间桶>/part-*.jsonl
```

文件在 checkpoint 或有界输入结束时提交。一次成功翻译的输出示例：

```json
{
  "id": "t1",
  "job": "translation",
  "text": "Hello, world!",
  "status": "success",
  "result": {
    "success": true,
    "translation": "你好，世界！",
    "reason": ""
  },
  "error": "",
  "attempts": 1
}
```

同一业务 key 内，已完成的同 ID、同内容事件在去重有效期内不会重复处理或输出；
同 ID 不同内容进入 sink2，错误为 `event_id_conflict`。每次独立运行应使用新的输出目录；
从 checkpoint 恢复时保留原输出目录。

需要持续读取新增文件时，使用目录 source：

```bash
uv run lg4flink chat --input /absolute/path/inbox --monitor-interval-ms 1000
```

先在目录外写好文件，再原子移动到监听目录；不要修改已经处理的文件。

## 配置与参数

`.env` 配置项如下，也可以通过进程环境变量设置：

| 环境变量 | 默认值 / 要求 |
| --- | --- |
| `OPENAI_API_KEY` | 必填，由用户配置 |
| `OPENAI_BASE_URL` | OpenAI 兼容的 endpoint |
| `OPENAI_MODEL` | 模型名 |
| `LLM_TIMEOUT_SECONDS` | `60` |
| `LLM_MAX_TOKENS` | `4096` |
| `LLM_MAX_ATTEMPTS` | `2`，可被 `--max-attempts` 覆盖 |
| `POSTGRES_URI` | PostgreSQL backend 必填，本地示例连接串见 `.env.example` |

SDK 在 Python worker 的 `open()` 中创建。本地 worker 继承加载后的环境变量。

查看完整命令帮助：

```bash
uv run lg4flink --help
```

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--input` | `data/<job>.jsonl` | 输入文件或目录，支持路径和文件系统 URI |
| `--output` | `output/<job>/<run_id>/` | 输出根目录 |
| `--checkpointer` | `flink` | `flink` 或 `postgres` |
| `--parallelism` | `1` | Flink 并行度 |
| `--max-attempts` | 环境变量或 `2` | 每阶段最大尝试次数，1～10 |
| `--run-id` | 自动生成 | 状态命名空间；恢复时必须显式传入原值 |
| `--checkpoint-interval-ms` | `1000` | Flink checkpoint 间隔 |
| `--checkpoint-dir` | 由 Flink 配置决定 | 持久化 checkpoint 目录，恢复场景应显式指定 |
| `--monitor-interval-ms` | `0` | 大于 0 时持续发现新增文件；0 为有界读取 |
| `--state-ttl-seconds` | `86400` | 状态保留时间；0 关闭过期清理 |
| `--restore` | 未设置 | 已完成的 checkpoint/savepoint URI |
| `--window-seconds` | `60` | diagnosis 事件时间窗口长度 |
| `--watermark-delay-ms` | `2000` | diagnosis 最大乱序时间 |
| `--error-rate-threshold` | `0.1` | diagnosis 错误率触发阈值，范围 (0, 1] |
| `--min-requests` | `100` | diagnosis 窗口最少请求数 |

前三个示例的重试由 LangGraph 的重试边控制，diagnosis 使用 LangChain `ModelRetryMiddleware`；
SDK 自身重试关闭。工单分类和回复生成分别计算尝试次数。
输入与模型错误进入 sink2；状态存储、配置等基础设施错误会传播给 Flink，触发其失败处理。

## 状态存储

### Flink 托管状态

默认使用 PyPI 包 `lg-flink-state-saver[flink,agent]==0.3.0`，本仓库只保留业务算子和工作流。

`0.3.0` 将包内 `StateIO.call()` 改名为 `run_on_operator_thread()`，
将 `StateIO.run()` 改名为 `run_graph_callback()`。
示例不直接调用 `StateIO`；`FlinkStateSaver.from_runtime_context()`、`invoke()`、
`bind()`、`run()` 和 `clear_key()` 的现有调用方式仍可使用，无需兼容旧名称。

[operator.py](src/lg4flink/operator.py) 通过包的公开接口管理 saver：

```python
from lg_flink_state_saver import FlinkStateSaver

# open(runtime_context)：创建状态和编译图
self.saver = FlinkStateSaver.from_runtime_context(runtime_context)
self.graph = build_graph(self.job, self.client, self.saver, self.max_attempts)

# process_element：当前 Flink key 对应唯一 thread_id
result = self.saver.invoke(self.graph, graph_input(event), thread_id=thread_id)

# close()：释放执行线程
self.saver.close()
```

一个 LangGraph thread 对应一个 Flink 业务 key，子图通过 namespace 隔离。
包负责注册 MapState / ValueState、增量 channel blob、pending writes、线程调度和读取缓存。
图在工作线程同步执行，状态读写由算子线程处理，写入返回前交给 Flink state API。
不再需要在示例中维护本地 saver、StateIO 或手动绑定、调度代码。

`saver.invoke()` 使用 `durability="sync"`，成功返回后自动执行 `keep_latest` 清理，
保留最新可恢复 checkpoint 及其依赖，回收无引用的历史数据；执行抛异常时保留恢复所需记录。
因此不保留完整图执行历史，不能依赖已删除 checkpoint 做时间旅行或分叉。
清理会扫描当前 key 的状态条目；这里只限制历史版本，消息列表大小仍由工作流控制。
Flink backend 的状态与 Flink checkpoint 一起回滚，无需额外恢复游标。
包的详细 API 和保留规则见 [官方文档](https://github.com/Sud0x67/lg-flink-state-saver)。

默认按整个 key 的闲置时间清理状态，使用 Flink processing-time timer，持续处理新事件会续期，
去重命中不续期。去重条目另外使用从完成写入起计算的 Flink state TTL。
共享 blob 与其 checkpoint 一起清理，timer 随 Flink checkpoint 恢复。

### PostgreSQL

先在 `.env` 中配置 `POSTGRES_URI`。使用仓库提供的本地 PostgreSQL 时，连接串为：

```dotenv
POSTGRES_URI=postgresql://langgraph:local-demo-only@localhost:54329/langgraph
```

```bash
uv sync --extra postgres
docker compose up -d --wait postgres
uv run --extra postgres python scripts/init_postgres.py
uv run --extra postgres lg4flink chat --checkpointer postgres --run-id pg-demo-001
```

初始化脚本调用官方 `PostgresSaver.setup()`，应在启动并行 worker 前执行一次。
每个 worker 通过 context manager 创建和关闭 saver。容器端口仅绑定本机，数据保存在 Docker volume 中。
使用完可停止服务并保留数据：

```bash
docker compose stop postgres
```

`run_id + job + business key` 共同组成 thread ID。Flink keyed state 保存 checkpoint 游标，
恢复时从该游标继续，避免读到数据库中尚未对应到已完成 Flink checkpoint 的会话状态。
同一个 thread 应由单个作业写入。Flink state TTL 不会自动删除 PostgreSQL 表中的历史记录。

### 一致性与边界

当前示例同步、逐记录调用 `graph.invoke()`。Flink backend 的 checkpoint 和 pending writes
在 saver 调用期间直接写入 MapState。PyFlink 内部仍可能缓存状态更新，bundle 结束时提交，
Flink 在 checkpoint 前会先结束当前 Python bundle。本项目设置 `bundle.size=1`。

`put()` 返回或 `durability="sync"` 都不代表一次 Flink checkpoint 已完成。
进程中途退出时，仍从最近完成的 Flink checkpoint 重放记录，LLM 请求可能再次执行；
直接写入 MapState 不提供每个 LangGraph superstep 的独立持久化保证。
Flink 文件输出和托管状态参与 checkpoint，LLM HTTP 请求及外部服务写入不保证 exactly-once，
有副作用的工具应按事件 ID 实现业务幂等。

自动清理限制历史版本数量，不限制当前状态大小；普通列表 channel 变化时，仍会序列化整个新列表。
PostgreSQL 的历史记录需要单独管理。

## 恢复与集群运行

使用共享目录保存输入、输出和 checkpoint，例如持续监听文件目录：

```bash
uv run lg4flink chat --run-id chat-prod-001 \
  --input file:///shared/input \
  --output file:///shared/output/chat-prod-001 \
  --checkpoint-dir file:///shared/checkpoints \
  --monitor-interval-ms 1000
```

从已完成的 checkpoint 恢复，并调整并行度：

```bash
uv run lg4flink chat --run-id chat-prod-001 \
  --input file:///shared/input \
  --output file:///shared/output/chat-prod-001 \
  --checkpoint-dir file:///shared/checkpoints \
  --monitor-interval-ms 1000 \
  --restore file:///shared/checkpoints/JOB_ID/chk-N \
  --parallelism 2
```

包使用默认的 `lg-flink-v1-*` 状态名称，与早期本地实现的 `langgraph-*-v2` 不兼容。
早期本地实现的 checkpoint/savepoint 不能直接恢复；应启动新作业，或先单独完成状态迁移。
以上恢复说明适用于已使用此包生成的 checkpoint/savepoint。

恢复时保留原 `run-id`、backend、输入输出路径、算子 UID、saver 状态前缀和兼容的状态 schema。
`--restore` 必须指定实际完成的 checkpoint/savepoint，不会自动选择最新目录。
短小有界作业可能在首个周期 checkpoint 完成前结束，因此不一定留下可恢复目录。

部署独立 Flink 集群时，将项目和依赖安装到各 worker 的 Python 3.11 环境，
使用一致的 Flink 版本和可执行文件路径，通过 Flink 的 Python 作业提交方式运行 `jobs/*.py`。
输入、输出和 checkpoint URI 必须可由所有相关节点访问；S3 等 URI 还需要对应的 Flink 文件系统插件。

## 验证

离线测试使用测试目录内的模型替身和本地 OpenAI 兼容 HTTP 服务，不需要真实 API key：

```bash
uv run ruff check .
uv run pytest -m 'not integration' -q
uv run pytest -m integration -k 'not postgres' -q
```

PostgreSQL 集成测试需要先启动数据库，并通过进程环境提供 `POSTGRES_URI`。
如果测试数据库的连接串已写入 `.env`，可以这样运行：

```bash
uv run --env-file .env --extra postgres pytest -m postgres -q
```

测试覆盖分流与重试、会话隔离、包集成后的最新状态保留、pending writes 与中断恢复、
PostgreSQL 游标回滚、真实 Flink checkpoint 恢复、并行度调整和闲置 key 清理。
saver 内部的存储和缓存算法测试由 `lg-flink-state-saver` 项目维护。
告警测试另覆盖自主工具循环、独立 Agent 运行、消息状态序列化与恢复、调用上限、
加权错误率、真实 Flink 未完成窗口恢复及迟到指标分流。

真实 API 冒烟脚本会读取 `.env`，依次启动四个实际 PyFlink 作业并产生模型调用费用：

```bash
uv run python scripts/smoke_live.py
```

## 代码结构

```text
jobs/                       四个独立作业入口
data/                       默认 JSONL 输入
src/lg4flink/
  config.py                 .env 加载
  runner.py                 CLI、文件 source 和双 sink
  operator.py               KeyedProcessFunction 与 saver 生命周期
  graphs.py                 三个 LangGraph 工作流
  alerts.py                 指标校验、事件时间窗口与异常触发
  diagnosis.py              LangChain create_agent 与薄适配层
  diagnosis_tools.py        只读诊断工具与本地模拟证据
  llm.py                    OpenAI 兼容调用与输出校验
scripts/                    PostgreSQL 初始化和真实 API 冒烟验证
tests/                      单元测试与 PyFlink 集成测试
```
