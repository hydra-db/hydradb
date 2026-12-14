from __future__ import annotations

import asyncio
import json
import os
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

# 1. Validate the Rust PyO3 extension linker immediately on import
from hydradb._hydradb import (
    CypherEngine,
    HydraClient as _RawHydraClient,
    MetricsSnapshot,
    QueryPageResult,
    QueryResult,
)

# Optional translation / terminology backends (graceful fallback if not installed)
try:
    from freetranslate.googletranslate import GoogleTranslate
except ImportError:
    GoogleTranslate = None  # type: ignore[assignment]

try:
    import pyoxigraph  # Local RDF / SPARQL store + federated Wikidata lookups
except ImportError:
    pyoxigraph = None  # type: ignore[assignment]

try:
    import gradio as gr
except ImportError:
    gr = None  # type: ignore[assignment]


DEFAULT_TARGET_LANGS = ["es", "fr", "de", "ja", "vi"]

COMMON_UI_TERMS = [
    ("menu.file", "File"),
    ("menu.edit", "Edit"),
    ("menu.view", "View"),
    ("menu.save", "Save"),
    ("menu.settings", "Settings"),
    ("action.cancel", "Cancel"),
    ("action.export", "Export"),
]


class HydraTerminologyCache:
    """Dogfoods HydraDB via `_hydradb` to cache UI/software terms across N languages."""

    def __init__(self, db_path: str, engine: CypherEngine | None = None) -> None:
        self.db_path = db_path
        self.client = _RawHydraClient.open_local(
            path=db_path,
            namespace="demo",
            graph_id="l10n_terms",
            cell_id="cell-0",
            cypher_engine=engine,
        )
        self.last_bookmark: str | None = None

    def _exec(self, cypher: str, params: dict[str, Any] | None = None) -> QueryResult:
        res = self.client.execute(
            cypher=cypher,
            params=params,
            bookmark=self.last_bookmark,
        )
        if res["bookmark"]:
            self.last_bookmark = res["bookmark"]
        return res

    def lookup(self, source_text: str, target_lang: str) -> str | None:
        res = self._exec(
            """
            MATCH (t:Term {source: $src})-[r:TRANSLATED_TO {lang: $lang}]->(tr:Translation)
            RETURN tr.text AS text
            LIMIT 1
            """,
            {"src": source_text, "lang": target_lang},
        )
        return res["rows"][0][0] if res["rows"] else None

    def store(self, key: str, source_text: str, target_lang: str, translated_text: str, provider: str) -> None:
        self._exec(
            """
            MERGE (t:Term {source: $src})
            SET t.key = $key
            MERGE (tr:Translation {lang: $lang, text: $translated})
            MERGE (t)-[r:TRANSLATED_TO {lang: $lang}]->(tr)
            SET r.provider = $provider
            """,
            {
                "key": key,
                "src": source_text,
                "lang": target_lang,
                "translated": translated_text,
                "provider": provider,
            },
        )

    def all_terms(self) -> list[list[Any]]:
        res = self._exec(
            """
            MATCH (t:Term)-[r:TRANSLATED_TO]->(tr:Translation)
            RETURN t.key AS key, t.source AS source, r.lang AS lang, tr.text AS translation, r.provider AS provider
            """
        )
        return res["rows"]


async def _translate_remote(text: str, target_lang: str) -> tuple[str, str]:
    """Translate via freetranslate if available, otherwise return a tagged stub."""
    if GoogleTranslate is not None:
        gt = GoogleTranslate()
        result = await gt.translate(text, target_lang)
        return result.translated_text, "freetranslate"
    return f"[{target_lang}] {text}", "stub-offline"


def wikidata_term_lookup(term: str, lang: str = "es") -> str:
    """Federated SPARQL query to Wikidata for canonical software/UI labels (+ pyoxigraph check)."""
    sparql = f"""
    SELECT ?item ?label WHERE {{
      ?item rdfs:label "{term}"@en .
      ?item rdfs:label ?label .
      FILTER(LANG(?label) = "{lang}")
    }} LIMIT 3
    """
    url = "https://wikidata.org" + urllib.parse.quote(sparql)
    req = urllib.request.Request(url, headers={"User-Agent": "HydraDB-Translate-Demo/0.1"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        bindings = data.get("results", {}).get("bindings", [])
        labels = [b["label"]["value"] for b in bindings if "label" in b]

        # Validate pyoxigraph local RDF triple insertion if installed
        if pyoxigraph is not None and labels:
            store = pyoxigraph.Store()
            subj = pyoxigraph.NamedNode(f"https://hydradb.local{urllib.parse.quote(term)}")
            pred = pyoxigraph.NamedNode("http://w3.org")
            store.add(pyoxigraph.Quad(subj, pred, pyoxigraph.Literal(labels[0], language=lang)))

        return ", ".join(dict.fromkeys(labels)) if labels else "(no Wikidata label match)"
    except Exception as exc:
        return f"(Wikidata lookup skipped: {exc})"


async def localize_batch(
    cache: HydraTerminologyCache,
    items: list[tuple[str, str]],
    target_langs: list[str],
) -> list[dict[str, str]]:
    """Translate `(key, source_text)` pairs into `target_langs`, serving repeats from HydraDB."""
    output: list[dict[str, str]] = []
    for key, src in items:
        for lang in target_langs:
            cached = cache.lookup(src, lang)
            if cached is not None:
                output.append({"key": key, "source": src, "lang": lang, "text": cached, "source_hit": "hydradb"})
                continue

            translated, provider = await _translate_remote(src, lang)
            cache.store(key, src, lang, translated, provider)
            output.append({"key": key, "source": src, "lang": lang, "text": translated, "source_hit": provider})
    return output


def parse_input_lines(raw_text: str) -> list[tuple[str, str]]:
    """Accept `key=English Text` lines, `.pot` `msgid` lines, or plain UI strings."""
    items: list[tuple[str, str]] = []
    for idx, line in enumerate(raw_text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("msgid "):
            val = stripped.removeprefix("msgid ").strip().strip('"')
            if val:
                items.append((f"pot.{idx}", val))
        elif "=" in stripped:
            k, v = stripped.split("=", 1)
            items.append((k.strip(), v.strip()))
        else:
            items.append((f"ui.{idx}", stripped))
    return items


def run_cli_smoke_test(db_dir: str) -> HydraTerminologyCache:
    print(f"[1/3] Opening local HydraDB at {db_dir} via _hydradb...")
    cache = HydraTerminologyCache(db_dir)

    print(f"[2/3] Seeding {len(COMMON_UI_TERMS)} common UI terms into {DEFAULT_TARGET_LANGS}...")
    asyncio.run(localize_batch(cache, COMMON_UI_TERMS, DEFAULT_TARGET_LANGS))

    # Second pass validates zero-remote-call graph hits on repeated UI terms
    second_pass = asyncio.run(localize_batch(cache, [("menu.file", "File"), ("menu.save", "Save")], ["es", "ja"]))
    print("[3/3] Repeat lookup check (should hit 'hydradb'):", second_pass)
    print("HydraDB metrics:", cache.client.metrics())
    return cache


def launch_gradio(cache: HydraTerminologyCache) -> None:
    if gr is None:
        print("Gradio not installed (`pip install gradio`); CLI smoke test completed.")
        return

    def ui_translate(raw_terms: str, langs_csv: str, use_wikidata: bool) -> tuple[list[list[str]], str, dict[str, Any]]:
        langs = [c.strip() for c in langs_csv.split(",") if c.strip()] or ["es", "fr"]
        items = parse_input_lines(raw_terms)
        rows = asyncio.run(localize_batch(cache, items, langs))
        table = [[r["key"], r["source"], r["lang"], r["text"], r["source_hit"]] for r in rows]

        wiki_notes = ""
        if use_wikidata and items:
            wiki_notes = "\n".join(
                f"{src} ({langs[0]}): {wikidata_term_lookup(src, langs[0])}" for _, src in items[:5]
            )
        return table, wiki_notes, dict(cache.client.metrics())

    with gr.Blocks(title="HydraDB UI Localizer") as demo:
        gr.Markdown("## HydraDB Dogfood Localizer (`_hydradb` PyO3 Extension)")
        with gr.Row():
            inp = gr.Textbox(
                label="UI Strings (`key=Value`, `.pot` `msgid`, or plain lines)",
                value="menu.file=File\nmenu.save=Save\ndialog.confirm=Are you sure?",
                lines=6,
            )
            langs = gr.Textbox(label="Target Languages (comma-separated)", value="es, fr, de, ja, vi")
        wiki_chk = gr.Checkbox(label="Query Wikidata SPARQL for canonical labels", value=False)
        btn = gr.Button("Localize & Cache in HydraDB")
        out_table = gr.Dataframe(headers=["Key", "Source", "Lang", "Translation", "Source"])
        out_wiki = gr.Textbox(label="Wikidata SPARQL Notes", lines=3)
        out_metrics = gr.JSON(label="HydraDB Client Metrics")

        btn.click(ui_translate, inputs=[inp, langs, wiki_chk], outputs=[out_table, out_wiki, out_metrics])

    demo.launch()


if __name__ == "__main__":
    db_dir = os.environ.get("HYDRADB_DEMO_DIR") or tempfile.mkdtemp(prefix="hydradb_translate_")
    Path(db_dir).mkdir(parents=True, exist_ok=True)
    cache = run_cli_smoke_test(db_dir)
    if os.environ.get("HYDRADB_UI", "1") == "1":
        launch_gradio(cache)
