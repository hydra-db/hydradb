from __future__ import annotations

import gettext
from pathlib import Path
from django.utils.translation import get_language

from hydradb._hydradb import HydraClient


class HydraGettextCatalog(gettext.NullTranslations):
    """Drop-in `gettext` fallback that resolves missing msgids from HydraDB."""

    def __init__(self, client: HydraClient, lang: str, fallback: gettext.NullTranslations | None = None) -> None:
        super().__init__(fp=None)
        self._client = client
        self._lang = lang
        if fallback is not None:
            self.add_fallback(fallback)

    def gettext(self, message: str) -> str:
        res = self._client.execute(
            "MATCH (t:Term {source: $src})-[:TRANSLATED_TO {lang: $lang}]->(tr:Translation) RETURN tr.text LIMIT 1",
            {"src": message, "lang": self._lang},
        )
        if res["rows"]:
            return res["rows"][0][0]
        return super().gettext(message)


def sync_po_file_with_hydradb(po_path: str | Path, client: HydraClient, lang: str) -> int:
    """Populate untranslated `msgstr ""` entries in a GNU `.po` file from HydraDB."""
    import polib  # `pip install polib`

    po = polib.pofile(str(po_path))
    updated = 0
    for entry in po.untranslated_entries():
        res = client.execute(
            "MATCH (t:Term {source: $src})-[:TRANSLATED_TO {lang: $lang}]->(tr:Translation) RETURN tr.text LIMIT 1",
            {"src": entry.msgid, "lang": lang},
        )
        if res["rows"]:
            entry.msgstr = res["rows"][0][0]
            updated += 1
    po.save()
    return updated
