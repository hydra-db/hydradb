from __future__ import annotations

from collections.abc import Iterator
from types import TracebackType
from typing import Any

from hydradb._hydradb import (
    CypherEngine,
    HydraClient as _RawHydraClient,
    MetricsSnapshot,
    QueryPageResult,
    QueryResult,
)


class HydraDB:
    """Ergonomic Python wrapper around the Rust `_HydraClient` PyO3 extension.

    Automatically tracks the latest causal consistency bookmark across mutations
    and reads unless an explicit `bookmark` or `strong=True` is passed.
    """

    def __init__(
        self,
        raw: _RawHydraClient,
        *,
        auto_bookmark: bool = True,
        default_page_size: int = 256,
    ) -> None:
        self._raw = raw
        self._auto_bookmark = auto_bookmark
        self._default_page_size = default_page_size
        self._last_bookmark: str | None = None

    @classmethod
    def open_local(
        cls,
        path: str,
        *,
        namespace: str = "default",
        graph_id: str = "default",
        cell_id: str = "cell-0",
        cypher_engine: CypherEngine | None = None,
        auto_bookmark: bool = True,
        default_page_size: int = 256,
    ) -> HydraDB:
        """Open an embedded local SlateDB-backed HydraDB instance at `path`."""
        raw = _RawHydraClient.open_local(
            path=path,
            namespace=namespace,
            graph_id=graph_id,
            cell_id=cell_id,
            cypher_engine=cypher_engine,
        )
        return cls(raw, auto_bookmark=auto_bookmark, default_page_size=default_page_size)

    @classmethod
    def connect(
        cls,
        endpoint: str,
        *,
        namespace: str = "default",
        graph_id: str = "default",
        cell_id: str = "cell-0",
        bearer_token: str | None = None,
        cypher_engine: CypherEngine | None = None,
        auto_bookmark: bool = True,
        default_page_size: int = 256,
    ) -> HydraDB:
        """Connect to a remote HydraDB node via TCP query transport."""
        raw = _RawHydraClient.connect(
            endpoint=endpoint,
            namespace=namespace,
            graph_id=graph_id,
            cell_id=cell_id,
            bearer_token=bearer_token,
            cypher_engine=cypher_engine,
        )
        return cls(raw, auto_bookmark=auto_bookmark, default_page_size=default_page_size)

    @property
    def last_bookmark(self) -> str | None:
        """Most recent causal bookmark observed on this client session."""
        return self._last_bookmark

    def _resolve_bookmark(self, bookmark: str | None, strong: bool) -> str | None:
        if strong or bookmark is not None:
            return bookmark
        return self._last_bookmark if self._auto_bookmark else None

    def _record_bookmark(self, bookmark: str | None) -> None:
        if self._auto_bookmark and bookmark is not None:
            self._last_bookmark = bookmark

    def execute(
        self,
        cypher: str,
        params: dict[str, Any] | None = None,
        *,
        bookmark: str | None = None,
        strong: bool = False,
        timeout_ms: int | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        caller_step: str | None = None,
        query_id: str | None = None,
    ) -> QueryResult:
        """Execute an OpenCypher query and return the raw result dictionary."""
        res = self._raw.execute(
            cypher=cypher,
            params=params,
            bookmark=self._resolve_bookmark(bookmark, strong),
            strong=strong,
            timeout_ms=timeout_ms,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            caller_step=caller_step,
            query_id=query_id,
        )
        self._record_bookmark(res["bookmark"])
        return res

    def query_dicts(
        self,
        cypher: str,
        params: dict[str, Any] | None = None,
        *,
        bookmark: str | None = None,
        strong: bool = False,
        timeout_ms: int | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        caller_step: str | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a query and map each row into a `{column_name: value}` dict."""
        res = self.execute(
            cypher,
            params=params,
            bookmark=bookmark,
            strong=strong,
            timeout_ms=timeout_ms,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            caller_step=caller_step,
        )
        cols = res["columns"]
        return [dict(zip(cols, row, strict=True)) for row in res["rows"]]

    def iter_rows(
        self,
        cypher: str,
        params: dict[str, Any] | None = None,
        *,
        page_size: int | None = None,
        bookmark: str | None = None,
        strong: bool = False,
        timeout_ms: int | None = None,
        as_dicts: bool = False,
    ) -> Iterator[list[Any] | dict[str, Any]]:
        """Stream rows lazily across server-side cursors until exhausted."""
        effective_page_size = page_size or self._default_page_size
        effective_bookmark = self._resolve_bookmark(bookmark, strong)
        cursor: int | None = None
        query_id: str | None = None

        while True:
            page: QueryPageResult = self._raw.execute_page(
                cypher=cypher,
                page_size=effective_page_size,
                cursor=cursor,
                params=params,
                bookmark=effective_bookmark if cursor is None else None,
                strong=strong if cursor is None else False,
                timeout_ms=timeout_ms,
                query_id=query_id,
            )
            query_id = page["query_id"]
            self._record_bookmark(page["bookmark"])

            cols = page["columns"]
            for row in page["rows"]:
                yield dict(zip(cols, row, strict=True)) if as_dicts else row

            cursor = page["next_cursor"]
            if cursor is None:
                break

    def cancel(self, query_id: str) -> None:
        """Cancel an in-flight query by its `query_id`."""
        self._raw.cancel(query_id)

    def metrics(self) -> MetricsSnapshot:
        """Return a snapshot of query execution counters."""
        return self._raw.metrics()

    def __enter__(self) -> HydraDB:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        # Rust `Arc` handles cleanup on drop; hook preserved for future explicit close()
        return None
