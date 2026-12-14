from typing import Any, Literal, TypedDict

CypherEngine = Literal["legacy", "experimental", "datafusion"]

class QueryResult(TypedDict):
    query_id: str
    columns: list[str]
    rows: list[list[Any]]
    read_epoch: int | None
    bookmark: str | None

class QueryPageResult(TypedDict):
    query_id: str
    columns: list[str]
    rows: list[list[Any]]
    next_cursor: int | None
    read_epoch: int | None
    bookmark: str | None

class MetricsSnapshot(TypedDict):
    queries_started: int
    queries_completed: int
    queries_failed: int
    rows_returned: int
    execution_duration_us: int

class HydraClient:
    """In-process or remote client for HydraDB."""

    @staticmethod
    def open_local(
        path: str,
        namespace: str = "default",
        graph_id: str = "default",
        cell_id: str = "cell-0",
        cypher_engine: CypherEngine | None = None,
    ) -> HydraClient:
        """Open an embedded local SlateDB-backed HydraDB instance at `path`."""
        ...

    @staticmethod
    def connect(
        endpoint: str,
        namespace: str = "default",
        graph_id: str = "default",
        cell_id: str = "cell-0",
        bearer_token: str | None = None,
        cypher_engine: CypherEngine | None = None,
    ) -> HydraClient:
        """Connect to a remote HydraDB node via TCP query transport."""
        ...

    def metrics(self) -> MetricsSnapshot:
        """Return a snapshot of query execution counters."""
        ...

    def execute(
        self,
        cypher: str,
        params: dict[str, Any] | None = None,
        bookmark: str | None = None,
        strong: bool = False,
        timeout_ms: int | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        caller_step: str | None = None,
        query_id: str | None = None,
    ) -> QueryResult:
        """Execute an OpenCypher query and return all rows."""
        ...

    def execute_page(
        self,
        cypher: str,
        page_size: int = 256,
        cursor: int | None = None,
        params: dict[str, Any] | None = None,
        bookmark: str | None = None,
        strong: bool = False,
        timeout_ms: int | None = None,
        query_id: str | None = None,
    ) -> QueryPageResult:
        """Execute or continue a server-cursor-paginated OpenCypher query."""
        ...

    def cancel(self, query_id: str) -> None:
        """Cancel an in-flight query by its `query_id`."""
        ...
