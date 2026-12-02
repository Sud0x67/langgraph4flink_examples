# 在 PyFlink 上运行 LangGraph 的示例

[English](README.en.md) | 简体中文

三个在 PyFlink Python 算子中运行 LangGraph 的示例：字符串翻译、多轮会话和工单处理。

```mermaid
flowchart LR
    A[文件 Source] --> B[解析输入与 key_by]
    B --> C[KeyedProcessFunction 中执行 LangGraph]
    C -->|成功| D[sink1]
    C -->|失败或人工处理| E[Side Output → sink2]
```

模型调用使用 OpenAI Chat Completions 协议。LangGraph checkpointer 默认使用 Flink 托管状态，
也支持官方 PostgreSQL `PostgresSaver`。本地运行会启动 PyFlink 自带的 MiniCluster 和 Python worker。

## 快速开始

需要 [uv](https://docs.astral.sh/uv/) 和可用的 Java 环境。本项目使用 Python 3.11，
固定 PyFlink 2.2.1、LangGraph 1.2.25，完整依赖见 [pyproject.toml](pyproject.toml) 和 [uv.lock](uv.lock)。
本地验证使用 Java 21；首次安装会下载 Flink JVM 依赖。

```bash
uv python install 3.11
uv sync
```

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
```

也可以通过各自的示例文件启动：

```bash
uv run python jobs/01_translation.py
uv run python jobs/02_chat.py
uv run python jobs/03_ticket_triage.py
```

默认读取 `data/<作业名>.jsonl`，结果写入 `output/<作业名>/<run_id>/`。
运行时会打印 `run_id` 和实际输出路径。文件读完后作业退出，执行模式为 STREAMING，开启 Flink checkpoint。

## 三个示例

| 作业 | Flink key | LangGraph 流程 | sink1 | sink2 |
| --- | --- | --- | --- | --- |
| `translation` | 事件 `id` | 翻译、结构校验、有限重试 | 翻译成功 | 模型调用失败、拒绝、空译文、输出结构错误、无效输入 |
| `chat` | `session_id` | 读取会话历史、生成回答、更新历史 | 回答成功 | 模型调用失败、无效输入 |
| `triage` | 工单 `id` | 分类、条件路由、知识库查询、生成回复 | 账单或技术问题的回复 | 其他类别转人工、模型调用失败、无效输入 |

翻译结果必须通过 Pydantic 校验，且 `success=true`、译文非空才进入 sink1。
这代表模型声明和结构校验通过，不包含独立的翻译质量评分。

会话示例保留最近 10 轮消息。默认数据中 alice、bob 交替发言，分别记住“小明”和“小红”。
工单示例的 `lookup_tool` 节点读取 [graphs.py](src/lg4flink/graphs.py) 中的本地知识库，
可在节点中接入 HTTP、数据库等外部服务。

每份默认数据都包含一条空输入；工单数据还包含一条需要人工处理的问题。
模型正常响应时，预期输出如下：

| 作业 | sink1 条数 | sink2 条数 |
| --- | ---: | ---: |
| translation | 3 | 1 |
| chat | 4 | 1 |
| triage | 2 | 2 |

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

重试由 LangGraph 的重试边控制，SDK 自身重试关闭。工单分类和回复生成分别计算尝试次数。
输入与模型错误进入 sink2；状态存储、配置等基础设施错误会传播给 Flink，触发其失败处理。

## 状态存储

### Flink 托管状态

默认实现位于 [flink_state_saver.py](src/lg4flink/flink_state_saver.py)。
一个 LangGraph thread 对应一个 Flink 业务 key，内部条目按 namespace 区分：

| MapState | 条目 key | 内容 |
| --- | --- | --- |
| `checkpoints` | namespace + checkpoint ID | 结构、简单值、metadata、父节点和 blob 引用 |
| `blobs` | namespace + channel + version | 复杂 channel 的序列化值 |
| `writes` | namespace + checkpoint ID + task ID + index | pending writes |
| `write_index` | namespace + checkpoint ID | pending write 条目的索引 |
| `heads` | namespace | 最新 checkpoint ID |

ValueState 保存 thread 身份、恢复游标和 key 过期时间。数据使用 LangGraph typed serializer 编码为二进制。
`put()` 根据 `new_versions` 保存变化的复杂 channel，未变化的版本继续复用；
`get_tuple()` 只读取目标 checkpoint 引用的数据，显式历史查询 `list()` 才扫描 checkpoint key。
版本号包含递增计数和 UUID 后缀，防止不同执行分支覆盖相同版本的 blob。

[state_io.py](src/lg4flink/state_io.py) 处理线程边界：图在专用线程同步执行，
状态读取、写入和清理由 `StateIO` 交给算子线程执行。
写入调用返回前，数据已交给 Flink state API，不等待整条记录结束。
`StateTable` 保留当前记录的读取缓存，成功写入后更新缓存，成功清理后使缓存失效。
图执行结束或失败时释放读取缓存，下一条记录重新绑定当前业务 key。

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

普通处理的读写量取决于当前状态和本次变更量；持续活跃 key 的历史仍会增长。
普通列表 channel 变化时，会序列化整个新列表。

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

恢复时保留原 `run-id`、backend、输入输出路径、算子 UID 和兼容的状态 schema。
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

测试覆盖分流与重试、会话隔离、pending writes、中断恢复、子图 namespace、分支版本隔离、
状态读写次数、真实 Flink checkpoint 恢复、并行度调整和闲置 key 清理。

真实 API 冒烟脚本会读取 `.env`，依次启动三个实际 PyFlink 作业并产生模型调用费用：

```bash
uv run python scripts/smoke_live.py
```

## 代码结构

```text
jobs/                       三个独立作业入口
data/                       默认 JSONL 输入
src/lg4flink/
  config.py                 .env 加载
  runner.py                 CLI、文件 source 和双 sink
  operator.py               KeyedProcessFunction 与 saver 生命周期
  graphs.py                 三个 LangGraph 工作流
  llm.py                    OpenAI 兼容调用与输出校验
  flink_state_saver.py       Flink 托管状态 checkpointer
  state_io.py               算子线程上的直接状态访问与读取缓存
scripts/                    PostgreSQL 初始化和真实 API 冒烟验证
tests/                      单元测试与 PyFlink 集成测试
```
