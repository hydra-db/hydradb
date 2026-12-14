from __future__ import annotations

from typing import Any
from django.conf import settings
from weblate.machinery.base import BaseAutoTranslation

from hydradb._hydradb import HydraClient


class HydraDBMachinery(BaseAutoTranslation):
    """Weblate machinery backend backed by HydraDB's `_hydradb` PyO3 extension."""

    name = "HydraDB Terminology & Etymology Graph"
    slug = "hydradb"
    max_score = 100
    cache_translations = False  # HydraDB is already the durable graph cache

    def __init__(self, settings_dict: dict[str, Any]) -> None:
        super().__init__(settings_dict)
        db_path = getattr(settings, "HYDRADB_L10N_PATH", "/var/lib/weblate/hydradb")
        endpoint = getattr(settings, "HYDRADB_L10N_ENDPOINT", None)

        if endpoint:
            self.client = HydraClient.connect(
                endpoint=endpoint,
                namespace="weblate",
                graph_id="tm_graph",
                bearer_token=getattr(settings, "HYDRADB_L10N_TOKEN", None),
            )
        else:
            self.client = HydraClient.open_local(
                path=db_path,
                namespace="weblate",
                graph_id="tm_graph",
            )
        self._bookmark: str | None = None

    def _exec(self, cypher: str, params: dict[str, Any]) -> dict[str, Any]:
        res = self.client.execute(cypher=cypher, params=params, bookmark=self._bookmark)
        if res["bookmark"]:
            self._bookmark = res["bookmark"]
        return res

    def download_translations(
        self,
        source_language: str,
        target_language: str,
        text: str,
        unit: Any,
        user: Any,
    ) -> list[dict[str, Any]]:
        """Query exact & fuzzy/cognate graph paths in HydraDB for Weblate's suggestion UI."""
        res = self._exec(
            """
            MATCH (t:Term {source: $src})-[r:TRANSLATED_TO {lang: $lang}]->(tr:Translation)
            RETURN tr.text AS target, 100 AS quality, t.source AS origin
            UNION
            MATCH (t:Term {source: $src})-[f:FUZZY_MATCH]->(m:Term)-[r:TRANSLATED_TO {lang: $lang}]->(tr:Translation)
            RETURN tr.text AS target, toInteger(f.score * 100) AS quality, m.source AS origin
            """,
            {"src": text, "lang": target_language},
        )

        suggestions: list[dict[str, Any]] = []
        for target_text, quality, origin in res["rows"]:
            suggestions.append(
                {
                    "text": target_text,
                    "quality": min(int(quality), self.max_score),
                    "service": f"{self.name} ({origin})",
                    "source": origin,
                }
            )
        return suggestions

    def record_unit_save(self, source_text: str, target_language: str, target_text: str) -> None:
        """Hook to feed human-approved Weblate translations back into HydraDB."""
        self._exec(
            """
            MERGE (t:Term {source: $src})
            MERGE (tr:Translation {lang: $lang, text: $target})
            MERGE (t)-[r:TRANSLATED_TO {lang: $lang}]->(tr)
            SET r.provider = 'weblate:human'
            """,
            {"src": source_text, "lang": target_language, "target": target_text},
        )
