# Examples for Using LangGraph on PyFlink

English | [简体中文](README.md)

Three examples that run LangGraph inside a PyFlink Python operator:
translation, conversational memory, and support ticket triage.

```mermaid
flowchart LR
    A[File Source] --> B[Parse input and key_by]
    B --> C[LangGraph in KeyedProcessFunction]
    C -->|Success| D[sink1]
    C -->|Failure or manual review| E[Side Output → sink2]
```

Model calls use the OpenAI Chat Completions protocol. LangGraph checkpoints
use Flink managed state by default, with the official PostgreSQL
`PostgresSaver` available as an alternative. Local execution starts the
MiniCluster and Python workers bundled with PyFlink.

## Quick start

Install [uv](https://docs.astral.sh/uv/) and a Java runtime. This project uses
Python 3.11, PyFlink 2.2.1, and LangGraph 1.2.25. See
[pyproject.toml](pyproject.toml) and [uv.lock](uv.lock) for dependencies.
Local validation used Java 21. The first installation downloads the Flink
JVM dependencies.

```bash
uv python install 3.11
uv sync
```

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
```

Each example also has a standalone entry point:

```bash
uv run python jobs/01_translation.py
uv run python jobs/02_chat.py
uv run python jobs/03_ticket_triage.py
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

Every sample dataset includes an empty input. The ticket dataset also has
one request requiring manual review. With successful model responses,
expected output counts are:

| Job | sink1 records | sink2 records |
| --- | ---: | ---: |
| translation | 3 | 1 |
| chat | 4 | 1 |
| triage | 2 | 2 |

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

Retries follow LangGraph edges; SDK retries are disabled. Ticket
classification and response generation count attempts separately.
Input and model failures go to sink2. Infrastructure failures, including
state storage and configuration errors, propagate to Flink's failure
handling.

## State storage

### Flink managed state

The default implementation is
[flink_state_saver.py](src/lg4flink/flink_state_saver.py).
Each LangGraph thread corresponds to a Flink business key. Entries within
that key are separated by namespace:

| MapState | Entry key | Contents |
| --- | --- | --- |
| `checkpoints` | Namespace + ID | Structure, simple values, metadata, refs |
| `blobs` | Namespace + channel + version | Complex channel value |
| `writes` | Namespace + ID + task + index | Pending write |
| `write_index` | Namespace + ID | Pending write entry keys |
| `heads` | Namespace | Latest checkpoint ID |

ValueState holds thread identity, the restore cursor, and key expiration
time. Entries use LangGraph's typed binary serializer.

`put()` uses `new_versions` to store changed complex channels and reuse
unchanged versions. `get_tuple()` reads only data referenced by the target
checkpoint. Only explicit history queries through `list()` scan checkpoint
keys. Version IDs include a counter and UUID suffix to isolate blobs on
different execution branches.

[state_io.py](src/lg4flink/state_io.py) handles thread boundaries. The graph
runs synchronously on a dedicated thread while the operator thread
services state reads, writes, and clears through `StateIO`. Each mutation
reaches the Flink state API before returning, without waiting for the
record to finish. `StateTable` retains a record-local read cache, updates
it after successful writes, and invalidates it after successful clears.
Read caches are released when graph execution succeeds or fails; the next
record binds its business key again.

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

Normal reads and writes depend on current state and changes in the current
execution. History still grows for continuously active keys. Updating a
regular list channel serializes the complete new list.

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

Keep the original run ID, backend, input and output locations, operator
UIDs, and a compatible state schema. `--restore` requires an actual
completed checkpoint/savepoint; it does not select the newest one.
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

Coverage includes routing, retries, session isolation, pending writes,
interrupt/resume, subgraph namespaces, branch version isolation, state I/O
counts, real Flink checkpoint recovery, rescaling, and idle key cleanup.

The live smoke script reads `.env`, starts all three real PyFlink jobs,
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
  llm.py                    OpenAI-compatible calls and output validation
  flink_state_saver.py       Flink managed-state checkpointer
  state_io.py               Direct operator-thread state I/O and read caching
scripts/                    PostgreSQL setup and live API smoke validation
tests/                      Unit and PyFlink integration tests
```
