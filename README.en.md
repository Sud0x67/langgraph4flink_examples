# Examples for Using LangGraph and LangChain on PyFlink

English | [简体中文](README.md)

Four examples running existing AI frameworks inside PyFlink Python operators:
LangGraph translation, conversational memory, and support ticket triage,
plus real-time alert diagnosis with autonomous LangChain `create_agent` tool calls.
Flink handles streaming and managed state; existing frameworks handle agents.
These examples do not depend on Flink Agents.

```mermaid
flowchart LR
    A[File Source] --> B[Parse input and key_by]
    B --> C[LangGraph / LangChain in KeyedProcessFunction]
    C -->|Success| D[sink1]
    C -->|Failure or manual review| E[Side Output → sink2]
```

Model calls use the OpenAI Chat Completions protocol. LangGraph checkpoints
use Flink managed state through
[lg-flink-state-saver](https://pypi.org/project/lg-flink-state-saver/) by default,
with the official PostgreSQL
`PostgresSaver` available as an alternative. Local execution starts the
MiniCluster and Python workers bundled with PyFlink.

## Quick start

Install [uv](https://docs.astral.sh/uv/) and a Java runtime. This project uses
Python 3.11, lg-flink-state-saver 0.3.0, PyFlink 2.2.1, LangGraph 1.2.25,
LangChain 1.5.2, and langchain-openai 1.8.5. See
[pyproject.toml](pyproject.toml) and [uv.lock](uv.lock) for dependencies.
Local validation used Java 21. The first installation downloads the Flink
JVM dependencies.

```bash
uv python install 3.11
uv sync
```

Alternatively, install the project and dependencies with pip in a Python 3.11
virtual environment:

```bash
pip install -e .
```

The project pins `lg-flink-state-saver[flink,agent]==0.3.0`;
both commands install it from PyPI. To upgrade the package separately in an
existing compatible PyFlink and agent environment:

```bash
pip install -U 'lg-flink-state-saver[flink,agent]==0.3.0'
```

When using uv for this project, use `uv sync --locked` for the locked versions.

Copy [.env.example](.env.example) to `.env` in the project root and fill in
your configuration. If `.env` already exists, edit it directly.

```dotenv
OPENAI_API_KEY=your_api_key
OPENAI_BASE_URL=your_openai_compatible_base_url
OPENAI_MODEL=your_model_name
```

Job entry points and helper scripts load the root `.env` automatically.
Existing environment variables take precedence.

```bash
uv run lg4flink translation
uv run lg4flink chat
uv run lg4flink triage
uv run lg4flink diagnosis
```

Each example also has a standalone entry point:

```bash
uv run python jobs/01_translation.py
uv run python jobs/02_chat.py
uv run python jobs/03_ticket_triage.py
uv run python jobs/04_alert_diagnosis.py
```

By default, jobs read `data/<job>.jsonl` and write to
`output/<job>/<run_id>/`. Each run prints its ID and output location.
Jobs run in STREAMING mode with Flink checkpointing enabled and exit when
the bounded file input is exhausted.

## Examples

| Job | Flink key | Graph | sink1 | sink2 |
| --- | --- | --- | --- | --- |
| `translation` | `id` | Translate, validate, retry | Translation | Errors |
| `chat` | `session_id` | Read history, answer, update | Answer | Errors |
| `triage` | `id` | Classify, look up, respond | Response | Review or errors |
| `diagnosis` | Service / alert ID | Agent tools | Diagnosis | Review / errors |

Translation results must pass Pydantic validation, report `success=true`,
and contain a nonempty translation to reach sink1. Failures include model
API errors, refusals, empty translations, invalid output, and invalid input.
This validates the model's declaration and output structure; it does not
independently score translation quality.

The chat example retains the latest 10 turns. Its sample input interleaves
two sessions, alice and bob, which separately remember the names 小明 and
小红. The ticket example's `lookup_tool` node reads the local knowledge base
in [graphs.py](src/lg4flink/graphs.py). Nodes can also call external HTTP
services or databases. Billing and technical tickets receive responses;
other categories go to manual review in sink2.

The first three datasets include an empty input. The ticket dataset also has
one request requiring manual review. Diagnosis includes an invalid metric and
a service without logs. With successful responses following the evidence rules,
expected counts are below; real models may choose different tools or conclusions.

| Job | sink1 records | sink2 records |
| --- | ---: | ---: |
| translation | 3 | 1 |
| chat | 4 | 1 |
| triage | 2 | 2 |
| diagnosis | 2 | 2 |

## Real-time alert diagnosis: LangChain + Flink

```text
Metric stream → validate + event timestamps/watermarks → per-service tumbling window
  → request count/error rate threshold → create_agent ↔ read-only diagnostic tools
  → diagnosis + actual tool trace (sink1), or review/errors (sink2)
```

```bash
uv run lg4flink diagnosis --parallelism 2
uv run python jobs/04_alert_diagnosis.py --window-seconds 60 \
  --error-rate-threshold 0.1 --min-requests 100
```

Use the existing `.env`. The model and OpenAI-compatible endpoint must support
**tool calling**, including the structured response tool used by `ToolStrategy`.
Provider-native JSON Schema output is not required.

Each metric is an incremental count, not a cumulative counter:

```json
{"id":"p1","service":"payment","timestamp_ms":1796263210000,"requests":100,"errors":20}
```

Defaults are 60-second event-time tumbling windows and a 2-second out-of-order
bound. Only windows with at least 100 requests and
`sum(errors) / sum(requests) >= 0.1` invoke the agent. Healthy windows produce
no output or model calls. Each service/window produces one stable alert ID:
`service:window_start_ms:window_end_ms`. Raw metrics are not deduplicated by ID;
upstream must supply unique increments, or repeated samples count again.

Read-only tools in [diagnosis_tools.py](src/lg4flink/diagnosis_tools.py)
use local fixtures:

| Tool | Purpose |
| --- | --- |
| `query_error_logs` | Logs for the current service and exact alert window |
| `get_recent_deployments` | Recent service deployments |
| `search_runbook` | Keyword search using a query chosen by the model |

Deployment queries cover one hour before the window starts through its end.
The first two tools obtain service/time bounds from LangChain `ToolRuntime`.
The model chooses tool order based on observations; no fixed lookup edges are
implemented. Payment connection pool errors can lead to deployment investigation;
search upstream timeouts can lead to dependency troubleshooting. Catalog is healthy
and does not invoke the agent. Inventory has no logs and should go to review.
Fixtures cover **2026-12-03 02:00–02:01 UTC**. For other times or services,
replace fixtures or connect real log, deployment, and knowledge services.

`result` contains `alert`, structured `diagnosis`, and `tool_calls` with call ID,
name, arguments, observations, and status. `attempts` counts actual model requests,
including retries. Evidence must reference IDs returned by tools and include a
log from this window. Missing or invented evidence and `needs_human=true` go to
sink2. ID validation does not independently establish the root cause.
The agent permits eight model turns, each with at most `--max-attempts` attempts.
Call limits, API errors, and invalid output also go to sink2.

`build_diagnosis_agent(model, checkpointer=None)` in
[diagnosis.py](src/lg4flink/diagnosis.py) also works outside Flink. Invoke it with
a user message containing the alert JSON, `context={"alert": alert}`, and
`config={"recursion_limit": 64}`. Inside Flink, `create_agent` directly uses the
package-provided `FlinkStateSaver` or official `PostgresSaver`. The operator retains
thread IDs, deduplication, TTL, and sinks; only PostgreSQL needs a Flink recovery
cursor. Each alert has a separate
agent key; each investigation starts with fresh messages. Flink manages window state.

To continuously consume new files:

```bash
mkdir -p /tmp/diagnosis-inbox
uv run lg4flink diagnosis --input /tmp/diagnosis-inbox \
  --monitor-interval-ms 1000 --run-id diagnosis-demo \
  --checkpoint-dir /tmp/diagnosis-checkpoints
```

Write files outside the directory and move them in atomically. In continuous mode,
later event timestamps must advance the watermark past the window end; wall-clock
time alone does not close the final window. A partition becomes idle after five
seconds so it cannot block active partitions. All-idle inputs do not advance time.
Bounded input closes remaining windows at EOF. Samples for already closed windows
go to sink2 as `late_metric` and do not trigger another alert. Keep window,
watermark, and threshold settings unchanged when restoring.

## Input and output

Input can be a file or directory. JSONL input has one event per line:

```jsonl
{"id":"t1","text":"Hello, world!","target_language":"Chinese"}
{"id":"c1","session_id":"alice","text":"你好，我叫小明。"}
{"id":"s1","text":"我的订单需要退款，订单号 A123。"}
```

Translation and ticket jobs also accept plain text, one string per line.
When `id` is omitted, the first 24 characters of the line's SHA-256 hash
become the event ID. Chat input requires `session_id`.

Use distinct, stable IDs for independent business events. Events for a
conversation should arrive in business order; ordering across multiple
files is not guaranteed.

```bash
uv run lg4flink translation \
  --input /absolute/path/input.txt \
  --output /absolute/path/results \
  --parallelism 2
```

Both outputs use Flink FileSink and contain JSONL files:

```text
<output>/
├── sink1/<time-bucket>/part-*.jsonl
└── sink2/<time-bucket>/part-*.jsonl
```

Files are committed at checkpoints or when bounded input ends. A successful
translation record looks like this, shown expanded for readability:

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

Within a business key, completed events with the same ID and content are
suppressed during the deduplication retention period. Reusing an ID with
different content routes an `event_id_conflict` error to sink2.

Use a fresh output directory for each independent run. Keep the original
output directory when restoring from a checkpoint.

To watch a directory for new files:

```bash
uv run lg4flink chat --input /absolute/path/inbox --monitor-interval-ms 1000
```

Write files outside the watched directory, then move them into it
atomically. Do not modify files that have already been processed.

## Configuration and arguments

Configure these values in `.env` or the process environment:

| Variable | Value or requirement |
| --- | --- |
| `OPENAI_API_KEY` | Required; supply your own key |
| `OPENAI_BASE_URL` | OpenAI-compatible endpoint |
| `OPENAI_MODEL` | Model name |
| `LLM_TIMEOUT_SECONDS` | `60` |
| `LLM_MAX_TOKENS` | `4096` |
| `LLM_MAX_ATTEMPTS` | `2`; overridden by `--max-attempts` |
| `POSTGRES_URI` | Required for PostgreSQL; see `.env.example` |

The SDK client is created in the Python worker's `open()` method. Local
workers inherit the loaded environment variables.

Show the complete command help:

```bash
uv run lg4flink --help
```

| Argument | Default | Description |
| --- | --- | --- |
| `--input` | `data/<job>.jsonl` | Input file, directory, or URI |
| `--output` | `output/<job>/<run_id>/` | Output root |
| `--checkpointer` | `flink` | `flink` or `postgres` |
| `--parallelism` | `1` | Flink parallelism |
| `--max-attempts` | Environment or `2` | Attempts per model stage, 1–10 |
| `--run-id` | Generated | State namespace; keep it when restoring |
| `--checkpoint-interval-ms` | `1000` | Flink checkpoint interval |
| `--checkpoint-dir` | Flink configuration | Durable checkpoint location |
| `--monitor-interval-ms` | `0` | Watch for new files when greater than 0 |
| `--state-ttl-seconds` | `86400` | State retention; 0 disables expiration |
| `--restore` | Unset | Completed checkpoint/savepoint URI |
| `--window-seconds` | `60` | Diagnosis event-time window size |
| `--watermark-delay-ms` | `2000` | Diagnosis out-of-order bound |
| `--error-rate-threshold` | `0.1` | Diagnosis error rate threshold, (0, 1] |
| `--min-requests` | `100` | Diagnosis minimum requests per window |

The first three jobs retry through LangGraph edges; diagnosis uses LangChain
`ModelRetryMiddleware`. SDK retries are disabled. Ticket
classification and response generation count attempts separately.
Input and model failures go to sink2. Infrastructure failures, including
state storage and configuration errors, propagate to Flink's failure
handling.

## State storage

### Flink managed state

The default backend uses the PyPI package `lg-flink-state-saver[flink,agent]==0.3.0`.
This repository retains the business operator and workflows.

Version `0.3.0` renames `StateIO.call()` to `run_on_operator_thread()` and
`StateIO.run()` to `run_graph_callback()`. These examples do not call `StateIO`
directly. Existing calls to `FlinkStateSaver.from_runtime_context()`, `invoke()`,
`bind()`, `run()`, and `clear_key()` remain valid; no old-name compatibility is
needed.

[operator.py](src/lg4flink/operator.py) manages the saver through public APIs:

```python
from lg_flink_state_saver import FlinkStateSaver

# open(runtime_context): create state and compile the graph
self.saver = FlinkStateSaver.from_runtime_context(runtime_context)
self.graph = build_graph(self.job, self.client, self.saver, self.max_attempts)

# process_element: one thread_id per Flink key
result = self.saver.invoke(self.graph, graph_input(event), thread_id=thread_id)

# close(): release the execution thread
self.saver.close()
```

Each LangGraph thread corresponds to one Flink business key; namespaces isolate
subgraphs. The package handles MapState / ValueState registration, incremental
channel blobs, pending writes, thread coordination, and read caching.
The graph runs synchronously on a worker thread while the operator thread
services state operations. Mutations reach the Flink state API before returning.
The examples no longer maintain a local saver, StateIO, or manual binding and
execution dispatch.

`saver.invoke()` uses `durability="sync"` and automatically prunes with
`keep_latest` after a successful return. It retains the latest recoverable
checkpoint and its dependencies, collecting unreferenced history. Execution
exceptions preserve records needed for recovery. Full execution history is
not retained; deleted checkpoints cannot be used for time travel or forks.
Pruning scans state entries for the current key. This bounds historical versions,
while workflows still control message-list size. The Flink backend rolls back
with Flink checkpoints and needs no separate recovery cursor.
See the [package documentation](https://github.com/Sud0x67/lg-flink-state-saver)
for API and retention details.

By default, processing-time timers expire an entire idle key. Processing a
new event refreshes the deadline; deduplication hits do not. Deduplication
entries also have their own Flink state TTL measured from completion.
Shared blobs expire with their checkpoints. Timers are restored through
Flink checkpointing.

### PostgreSQL

Set `POSTGRES_URI` in `.env`. For the local database provided by this
repository, use:

```dotenv
POSTGRES_URI=postgresql://langgraph:local-demo-only@localhost:54329/langgraph
```

```bash
uv sync --extra postgres
docker compose up -d --wait postgres
uv run --extra postgres python scripts/init_postgres.py
uv run --extra postgres lg4flink chat --checkpointer postgres --run-id pg-demo-001
```

The initialization script calls the official `PostgresSaver.setup()`.
Run it once before starting parallel workers. Each worker creates and
closes its saver through a context manager. The container port is bound to
localhost, and data is stored in a Docker volume.

Stop the database while retaining its data:

```bash
docker compose stop postgres
```

The thread ID combines `run_id`, job, and business key. Flink keyed state
stores a checkpoint cursor so recovery resumes from that cursor rather
than reading database state ahead of a completed Flink checkpoint.
Only one job should write to a given thread. Flink state TTL does not
automatically delete historical records in PostgreSQL.

### Consistency and limits

These examples call `graph.invoke()` synchronously for each record. With
the Flink backend, checkpoints and pending writes are written directly to
MapState during saver calls. PyFlink may still buffer state updates and
commits them when a Python bundle finishes. Flink finishes the current
bundle before checkpointing. This project sets `bundle.size=1`.

A returned `put()` call or `durability="sync"` does not mean a Flink
checkpoint has completed. Recovery still replays records from the latest
completed Flink checkpoint, so model requests may run again. Direct
MapState writes do not provide independent durability for each LangGraph
superstep.

File output and managed state participate in Flink checkpointing. LLM
HTTP requests and external service writes do not have an exactly-once
guarantee. Use event IDs to make side-effecting tools idempotent.

Automatic pruning bounds historical versions, not current state size. Updating
a regular list channel still serializes the complete new list. PostgreSQL
history requires separate management.

## Recovery and cluster execution

Use shared locations for input, output, and checkpoints. For example, to
continuously watch an input directory:

```bash
uv run lg4flink chat --run-id chat-prod-001 \
  --input file:///shared/input \
  --output file:///shared/output/chat-prod-001 \
  --checkpoint-dir file:///shared/checkpoints \
  --monitor-interval-ms 1000
```

Restore a completed checkpoint and change parallelism:

```bash
uv run lg4flink chat --run-id chat-prod-001 \
  --input file:///shared/input \
  --output file:///shared/output/chat-prod-001 \
  --checkpoint-dir file:///shared/checkpoints \
  --monitor-interval-ms 1000 \
  --restore file:///shared/checkpoints/JOB_ID/chk-N \
  --parallelism 2
```

The package uses the default `lg-flink-v1-*` state names, which are incompatible
with the earlier local implementation's `langgraph-*-v2` layout. Do not directly
restore a checkpoint/savepoint from that local implementation; start a new job
or complete a separate state migration first. The recovery instructions above
apply to checkpoints/savepoints created with this package.

Keep the original run ID, backend, input and output locations, operator
UIDs, saver state prefix, and a compatible state schema. `--restore` requires
an actual completed checkpoint/savepoint; it does not select the newest one.
A short bounded job may finish before its first periodic checkpoint and
therefore leave no recoverable checkpoint directory.

For a standalone Flink cluster, install the project and its dependencies
in every worker's Python 3.11 environment. Use matching Flink versions and
executable paths, and submit `jobs/*.py` through Flink's Python job
submission mechanism. Input, output, and checkpoint URIs must be reachable
from all relevant nodes. Schemes such as S3 require the appropriate Flink
filesystem plugin.

## Validation

Offline tests use model doubles and a local OpenAI-compatible HTTP server.
They do not require a real API key:

```bash
uv run ruff check .
uv run pytest -m 'not integration' -q
uv run pytest -m integration -k 'not postgres' -q
```

PostgreSQL integration tests require a running database and `POSTGRES_URI`
in the process environment. If the test database URI is in `.env`, run:

```bash
uv run --env-file .env --extra postgres pytest -m postgres -q
```

Coverage includes routing, retries, session isolation, latest-state retention
through the package, pending writes, interrupt/resume, PostgreSQL cursor rollback,
real Flink checkpoint recovery, rescaling, and idle key cleanup.
The `lg-flink-state-saver` project maintains tests for its storage and cache algorithms.
Diagnosis also covers autonomous tools, standalone agent execution, message-state
serialization/restoration, call limits, weighted error rates, partial-window
recovery in real Flink, and late metric routing.

The live smoke script reads `.env`, starts all four real PyFlink jobs,
and makes billable model calls:

```bash
uv run python scripts/smoke_live.py
```

## Project structure

```text
jobs/                       Standalone job entry points
data/                       Default JSONL input
src/lg4flink/
  config.py                 .env loading
  runner.py                 CLI, file source, and two sinks
  operator.py               KeyedProcessFunction and saver lifecycle
  graphs.py                 Three LangGraph workflows
  alerts.py                 Metric validation, event-time windows, anomaly triggering
  diagnosis.py              LangChain create_agent and thin operator adapter
  diagnosis_tools.py        Read-only tools and local fixture evidence
  llm.py                    OpenAI-compatible calls and output validation
scripts/                    PostgreSQL setup and live API smoke validation
tests/                      Unit and PyFlink integration tests
```
