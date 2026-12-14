from typing import Any

from hydradb._hydradb import (
    HydraClient,
    MetricsSnapshot,
    QueryPageResult,
    QueryResult,
)

try:
    from hydradb._version import __version__
except ImportError:
    __version__ = "0.0.0+unknown"


def rows_as_dicts(result: QueryResult | QueryPageResult) -> list[dict[str, Any]]:
    """Zip `columns` and `rows` from an `execute()` or `execute_page()` result into dicts."""
    cols = result["columns"]
    return [dict(zip(cols, row, strict=True)) for row in result["rows"]]


__all__ = [
    "HydraClient",
    "MetricsSnapshot",
    "QueryPageResult",
    "QueryResult",
    "__version__",
    "rows_as_dicts",
]
