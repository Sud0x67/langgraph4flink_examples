# Four independent AI demos on PyFlink

English | [简体中文](README.md)

Four independently readable and runnable jobs: translation, multi-turn chat, ticket triage,
and window-based alert diagnosis. Each job owns its sample list, business state, graph/agent,
operator, and Flink topology. Input is a Python list; output is JSON through Flink `print()`.
Jobs stop after consuming the list. They use LangGraph / LangChain directly, without Flink Agents.

Every job defaults to `FlinkStateSaver` and also supports official `InMemorySaver` and `PostgresSaver`.
All model settings come from the project-root `.env`.

## Install and run

Requirements: Python 3.11, [uv](https://docs.astral.sh/uv/), and Java. Locally validated with Java 21.
Dependency versions are pinned in `pyproject.toml` and `uv.lock`.

```bash
uv python install 3.11
uv sync --locked
```

On first use, copy the configuration template. Edit an existing `.env` directly instead of replacing it.

```bash
cp .env.example .env
```

Set your model credentials and OpenAI-compatible endpoint:

```dotenv
OPENAI_API_KEY=your-key
OPENAI_BASE_URL=your-openai-compatible-endpoint
OPENAI_MODEL=your-model
LLM_TIMEOUT_SECONDS=60
LLM_MAX_TOKENS=4096
LLM_MAX_ATTEMPTS=2
CHECKPOINTER=flink
PARALLELISM=1
STATE_NAMESPACE=
```

The first three jobs request JSON responses via prompts. Diagnosis additionally requires tool calling,
including the structured response tool used by LangChain `ToolStrategy`.

Run each entry from the repository root:

```bash
uv run python -m jobs.translation
uv run python -m jobs.chat
uv run python -m jobs.ticket_triage
uv run python -m jobs.alert_diagnosis
```

These commands start a local PyFlink MiniCluster. No separate Flink deployment is needed.
Printed rows may have subtask prefixes such as `2> {"id": ...}`. Output across subtasks is unordered.

## Layout

```text
jobs/
├── translation.py          # list, state, graph, operator, main
├── chat.py                 # list, state, graph, operator, main
├── ticket_triage.py        # list, state, graph, operator, main
└── alert_diagnosis/
    ├── __main__.py         # metric list, topology, investigation operator
    ├── windows.py          # validation, event-time aggregation, thresholds
    ├── agent.py            # tool-calling agent and evidence validation
    └── tools.py            # local log, deployment, and runbook fixtures
common/
├── config.py               # .env, CLI settings, explicit worker configuration
├── llm.py                  # OpenAI and LangChain model clients
└── checkpointers.py        # saver lifecycle and invocation adapters
scripts/
├── init_postgres.py
└── smoke_live.py
```

Both `jobs` and `common` are installed as Python packages. There is no shared runner, business operator,
or graph factory branching on job names. Prompts and response schemas stay inside their owning jobs.

| Job | Topology | Key | Demonstrates |
| --- | --- | --- | --- |
| Translation | list → key_by → graph → print | event ID | structured translation, validation, bounded retries |
| Chat | list → key_by → graph → print | session ID | isolated alice/bob sessions, last 10 turns |
| Ticket triage | list → key_by → graph → print | ticket ID | classification, conditional routing, local knowledge lookup, reply/manual review |
| Alert diagnosis | list → service windows → alerts → key_by → agent → print | alert ID | event-time aggregation, autonomous tool selection, evidence checks |

Edit each entry's `EXAMPLES` list to change its input, and its own `main()` to change the topology.
All graph operators follow `key_by()` because the default saver requires a keyed runtime context.
Translation, tickets, and investigations save graph execution state too, with isolation by business ID.

## Select a saver

All four entries accept the same three backends:

```bash
uv run python -m jobs.translation --checkpointer flink
uv run python -m jobs.chat --checkpointer memory
uv run --extra postgres python -m jobs.ticket_triage --checkpointer postgres
uv run python -m jobs.alert_diagnosis --checkpointer memory
```

Alternatively set `CHECKPOINTER` in `.env`. `memory` selects LangGraph's `InMemorySaver`.

| Backend | Storage | Behavior |
| --- | --- | --- |
| `flink` (default) | Flink managed keyed state | checkpointed and rolled back with Flink state; no independent cross-run lookup |
| `memory` | current Python worker memory | thread isolation within one run; conversation history is lost on worker restart, recovery, or rescaling |
| `postgres` | PostgreSQL | persistent across connections/runs using stable thread IDs; no atomic commit with Flink checkpoints |

Each worker creates its client and saver in `open()` and closes them in `close()`.
Graphs receive the saver directly through `compile()` / `create_agent()`.
The shared adapter uses `FlinkStateSaver.from_runtime_context()` and `saver.invoke()` for managed state,
including the package's operator-thread scheduling. Other backends invoke the graph synchronously.
Successful Flink saver calls prune old graph checkpoints, retaining the latest recoverable state and
its dependencies rather than full time-travel history.

### PostgreSQL setup

```bash
uv sync --locked --extra postgres
docker compose up -d --wait postgres
```

Configure `POSTGRES_URI` in `.env`. The bundled local container uses:

```dotenv
POSTGRES_URI=postgresql://langgraph:local-demo-only@localhost:54329/langgraph
```

Initialize tables once before starting workers:

```bash
uv run --extra postgres python -m scripts.init_postgres
uv run --extra postgres python -m jobs.chat --checkpointer postgres --state-namespace chat-demo
```

Initialization calls official `PostgresSaver.setup()`. Parallel workers do not run migrations.
Each worker owns its database connection. Stop the container while retaining data with
`docker compose stop postgres`.

Thread IDs encode `[state_namespace, job, business_key]`. A fresh namespace is generated and printed
for each run by default. Set `STATE_NAMESPACE` or pass `--state-namespace` to reuse PostgreSQL
conversations. Re-running the complete list appends those turns again; there is no input deduplication.
Only one job instance should write to a given thread at a time.

## Configuration

Precedence: **matching CLI option > process environment > project-root `.env` > default**.
Model clients read `OPENAI_API_KEY`, `OPENAI_BASE_URL`, `OPENAI_MODEL`, `LLM_TIMEOUT_SECONDS`,
and `LLM_MAX_TOKENS`. The API key is required. Defaults are in `.env.example` and `common/config.py`.

The `.env` path is resolved from the source location rather than the current working directory.
Existing environment variables are not overwritten. Settings are read on submission and passed
explicitly to Python workers; clients are created inside worker `open()`.
The local `.env` is gitignored. Remote deployments must install/distribute the `jobs` and `common`
packages and their dependencies, with model/database configuration supplied on submission;
workers do not need access to the submission machine's `.env` path.

| Option | Environment variable | Default |
| --- | --- | --- |
| `--checkpointer` | `CHECKPOINTER` | `flink` |
| `--parallelism` | `PARALLELISM` | `1` |
| `--max-attempts` | `LLM_MAX_ATTEMPTS` | `2`, range 1–10 |
| `--state-namespace` | `STATE_NAMESPACE` | fresh per run |

Every entry supports `--help`. Diagnosis also accepts `--window-seconds` (60),
`--watermark-delay-ms` (2000), `--error-rate-threshold` (0.1), and `--min-requests` (100).

## Alert diagnosis

Metrics are count increments, not cumulative counters. Each increment belongs to one timestamped
window. Default aggregation uses 60-second tumbling event-time windows per service, triggering
investigation when total requests are at least 100 and `sum(errors) / sum(requests) >= 0.1`.
The bounded list source flushes remaining windows at end of input. Normal windows produce no
investigation and make no model call. Invalid/late metrics print error results.

The agent chooses tools and their order from observations. Tools read local simulated logs,
deployments, and runbooks. Default payment/search alerts have evidence; inventory lacks logs and
requires human review; catalog is healthy and does not trigger the agent.
Fixtures cover **2026-12-03 02:00–02:01 UTC (10:00–10:01 Asia/Shanghai)**.
Update `tools.py` fixtures when changing metric services or timestamps.

Reports include `alert`, `diagnosis`, observed `tool_calls`, `status`, `error`, and actual model call
count `attempts`. The agent has an eight-turn model call limit, with up to `--max-attempts` attempts
per turn. Evidence IDs must come from actual tool outputs and include a log in the alert window.
Missing evidence or `needs_human=true` produces a failure result. Evidence checks do not independently
prove root cause. Each investigation starts with fresh messages; Flink owns window aggregation state.

## Tests

Offline tests use deterministic models or a local OpenAI-compatible HTTP fixture, with no external
model calls and no real API key:

```bash
uv run pytest -q -m 'not integration and not postgres'
uv run ruff check common jobs scripts tests
uv run ruff format --check common jobs scripts tests
```

Run the real MiniCluster list-to-print integration tests:

```bash
uv run pytest -q -m 'integration and not postgres'
```

To test PostgreSQL persistence and all 12 job/backend combinations, use a disposable test database:

```bash
TEST_POSTGRES_URI='postgresql://langgraph:local-demo-only@localhost:54329/langgraph' \
  uv run --extra postgres pytest -q
```

PostgreSQL tests skip when `TEST_POSTGRES_URI` is unset; they do not load the database URI from your
real `.env`. They initialize saver tables and write under random namespaces in the specified database.

Optional real-model smoke tests use `.env` and consume model credits:

```bash
uv run python -m scripts.smoke_live
uv run --extra postgres python -m scripts.smoke_live --checkpointer postgres
```

## Scope

The old shared CLI, file source/sinks, dual outputs, directory monitoring, generic deduplication,
TTL, and recovery flags have been removed. The old `lg4flink` command and numbered entry scripts
are replaced by the module entries above. Old checkpoints are not a migration compatibility target.

Flink mode enables one-second checkpoints, but `print()` is not transactional and model HTTP requests
are not exactly-once. These demos provide no checkpoint restore entry. PostgreSQL mode no longer
has the previous Flink-coordinated recovery cursor. Production recovery requires a separate design
for stable sources, operator UIDs, checkpoint storage, and external-state consistency.
