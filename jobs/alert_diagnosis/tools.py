"""Read-only fixture tools. No dependency on Flink or its state API."""

from langchain.tools import ToolRuntime, tool

# All times are epoch milliseconds: 2026-12-03 02:00 UTC is the alert window.
DEPLOYMENTS = [
    {
        "id": "deploy-payment-v42",
        "service": "payment",
        "timestamp_ms": 1796262900000,
        "version": "v42",
        "change": "Database connection pool max_size reduced from 50 to 5",
    },
    {
        "id": "deploy-search-v17",
        "service": "search",
        "timestamp_ms": 1796259600000,
        "version": "v17",
        "change": "Updated search ranking configuration",
    },
]
ERROR_LOGS = [
    {
        "id": "log-payment-pool",
        "service": "payment",
        "timestamp_ms": 1796263210000,
        "message": "ConnectionPoolTimeout: all 5 database connections are in use",
    },
    {
        "id": "log-search-upstream",
        "service": "search",
        "timestamp_ms": 1796263220000,
        "message": "UpstreamTimeout: product-index request exceeded 2000ms",
    },
]
RUNBOOKS = [
    {
        "id": "runbook-db-pool",
        "keywords": ["database", "connection", "pool", "数据库", "连接池"],
        "content": "Check pool saturation and recent configuration changes. Compare max_size with "
        "the previous release; recommend restoring the previous value after human approval.",
    },
    {
        "id": "runbook-upstream",
        "keywords": ["upstream", "timeout", "product-index", "上游", "超时"],
        "content": "Check product-index availability and latency. Recommend circuit breaking or "
        "degraded search after human approval; a timeout alone does not prove a release caused it.",
    },
]


@tool
def get_recent_deployments(runtime: ToolRuntime[dict]) -> dict:
    """Read deployments for the current alert's service in the preceding hour, through window end."""
    alert = runtime.context["alert"]
    rows = [
        row
        for row in DEPLOYMENTS
        if row["service"] == alert["service"]
        and alert["window_start_ms"] - 3600000 <= row["timestamp_ms"] < alert["window_end_ms"]
    ]
    return {"deployments": rows}


@tool
def query_error_logs(runtime: ToolRuntime[dict]) -> dict:
    """Read error logs for the current alert's service and exact event-time window."""
    alert = runtime.context["alert"]
    rows = [
        row
        for row in ERROR_LOGS
        if row["service"] == alert["service"]
        and alert["window_start_ms"] <= row["timestamp_ms"] < alert["window_end_ms"]
    ]
    return {"logs": rows}


@tool
def search_runbook(query: str) -> dict:
    """Search local runbooks using observed errors, such as 'database pool' or 'upstream timeout'."""
    query = query.casefold()
    rows = [
        {"id": row["id"], "content": row["content"]}
        for row in RUNBOOKS
        if any(keyword in query for keyword in row["keywords"])
    ]
    return {"matches": rows}


DIAGNOSIS_TOOLS = [get_recent_deployments, query_error_logs, search_runbook]
