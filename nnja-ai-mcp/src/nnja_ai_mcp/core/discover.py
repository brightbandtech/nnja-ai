"""Discovery tools: find tables, describe them, and report coverage, schema changes and caveats.

Each function takes a ``Catalog`` and plain arguments and returns a JSON-ready dict. The MCP layer
(``nnja_ai_mcp.server``) only wraps them.
"""

from __future__ import annotations

import fnmatch
import re
from collections import defaultdict
from datetime import date
from typing import Any

from nnja_ai_mcp.core.catalog import Catalog, CatalogError, arraylake_identifier, column_suggestions, find_column
from nnja_ai_mcp.core.common import days_in, envelope, human_bytes, page, parse_day

STOPWORDS = {
    "a", "an", "and", "the", "of", "for", "in", "on", "to", "with", "data", "obs", "observation",
    "observations", "from", "by", "all", "me", "show", "find", "i", "want", "need", "over", "at",
}  # fmt: skip
# Columns every table carries (normalized in the decode), and provenance columns.
CANONICAL = ["OBS_TIME", "OBS_TIME_EPOCH", "LAT", "LON"]
PROVENANCE = ["SRC_FILENAME", "MSG_TYPE", "MSG_DATE", "MSG_IDX", "SUBSET_IDX"]
ID_COLUMNS = ["SAID", "TYP", "SID", "RPID", "ACRN", "ACID"]


NOFOLD = {"goes"}


def _norm(tok: str) -> str:
    """Cheap plural folding, so "winds" matches "wind"."""
    return (
        tok[:-1]
        if tok not in NOFOLD and len(tok) > 3 and tok.endswith("s") and not tok.endswith(("ss", "us", "is"))
        else tok
    )


def _tokens(text: str) -> list[str]:
    return [_norm(t) for t in re.split(r"[^a-z0-9]+", text.lower()) if t and t not in STOPWORDS]


def _phrase_in(phrase: str, query_tokens: list[str], query_text: str) -> bool:
    """True when every token of ``phrase`` (or of one of its alternates) is in the query.

    Handles 'GOES 16' vs 'goes-16', and labels with an alternate name in parentheses
    ('METOP-1 (Metop-B)').
    """
    alts = [a for a in re.split(r"[()]", phrase) if a.strip()]
    for alt in alts:
        pt = [_norm(t) for t in re.split(r"[^a-z0-9]+", alt.lower()) if t]
        if not pt:
            continue
        if all(t in query_tokens for t in pt):
            return True
        squashed = re.sub(r"[^a-z0-9]", "", alt.lower())
        if len(pt) > 1 and squashed and squashed in re.sub(r"[^a-z0-9]", "", query_text.lower()):
            return True
    return False


async def search(cat: Catalog, query: str, limit: int = 10) -> dict[str, Any]:
    """Rank tables, columns and platforms that match a free-text query.

    Matches on data path, message type, tank, NCEP title and description, group, curated aliases
    (e.g. "radiosonde" -> ADPUPA), column mnemonics and descriptions, and satellite / report-type
    labels. Every hit says why it matched.

    Args:
        cat: Catalog.
        query: Free text, e.g. "GOES-16 winds" or "radiosonde temperature".
        limit: Maximum tables to return (columns and platforms are capped separately).

    Returns:
        ``tables`` (ranked, with ``why``), ``columns`` and ``platforms`` hits.
    """
    q = query.strip()
    qt = _tokens(q)
    if not qt:
        raise ValueError("query has no searchable words")
    index = await cat.search_index()
    groups = await cat.groups()
    scored: list[tuple[float, dict[str, Any], list[str]]] = []
    column_hits: list[tuple[float, dict[str, Any]]] = []
    platform_hits: dict[tuple[str, str], dict[str, Any]] = {}

    for t in await cat.summaries():
        dp = t["table"]
        entry = index["tables"].get(dp, {})
        score, why = 0.0, []

        ident = {t["msg_type"].lower(), t["tank"].split("/")[-1].lower(), t["group"].lower(), t["slug"]}
        for tok in qt:
            if tok in ident:
                score += 6
                why.append(f"name '{tok}'")
        if q.lower().strip("/") in (dp.lower(), t["iceberg_name"].lower()):
            score += 20
            why.append("exact table name")

        title_tokens = set(_tokens(t["title"])) | set(_tokens(t["description"]))
        hits = [tok for tok in dict.fromkeys(qt) if tok in title_tokens and len(tok) > 1 and not tok.isdigit()]
        if hits:
            score += 3 * len(hits)
            why.append(f"title: {', '.join(hits)}")

        g = groups.get(t["group"], {})
        gtok = set(_tokens(g.get("label", ""))) | set(_tokens(g.get("blurb", "")))
        ghits = [
            tok for tok in dict.fromkeys(qt) if tok in gtok and len(tok) > 1 and not tok.isdigit() and tok not in hits
        ]
        if ghits:
            score += 1.5 * len(ghits)
            why.append(f"group '{g.get('label')}': {', '.join(ghits)}")

        ahits = [a for a in entry.get("aliases", []) if _phrase_in(a, qt, q)]
        if ahits:
            score += 4 * len(ahits)
            why.append(f"alias: {', '.join(ahits)}")
        primary = [a for a in entry.get("primary_for", []) if _phrase_in(a, qt, q)]
        if primary:
            score += 4
            why.append(f"primary table for {', '.join(primary)}")

        for kind, key, label in entry.get("platforms", []):
            if label and _phrase_in(label, qt, q):
                score += 5
                why.append(f"platform {label} ({kind.upper()}={key})")
                p = platform_hits.setdefault((kind, key), {"kind": kind, "key": key, "label": label, "tables": []})
                p["tables"].append(dp)

        for path, desc, units in entry.get("columns", []):
            leaf = path.split(".")[-1].replace("[]", "").lower()
            dtok = set(_tokens(desc))
            cs = 0.0
            if leaf in qt:
                cs += 4
            dh = [tok for tok in dict.fromkeys(qt) if tok in dtok and len(tok) > 1 and not tok.isdigit()]
            cs += len(dh) * (1.0 if len(dh) > 1 else 0.5)
            if cs >= 1.5:
                column_hits.append((cs, {"table": dp, "column": path, "description": desc, "units": units}))
                score += min(cs, 3) * 0.3

        if score > 0:
            scored.append((score, t, why))

    scored.sort(key=lambda x: (-x[0], -x[1]["rows"]))
    column_hits.sort(key=lambda x: (-x[0], x[1]["table"], x[1]["column"]))
    tables = [
        {
            "table": t["table"],
            "title": t["title"],
            "group": t["group"],
            "first_date": t["first_date"],
            "last_date": t["last_date"],
            "rows": t["rows"],
            "score": round(s, 1),
            "why": why or ["column matches"],
        }
        for s, t, why in scored[:limit]
    ]
    seen_cols: set[tuple[str, str]] = set()
    cols = []
    for _, c in column_hits:
        k = (c["column"].split(".")[-1], c["description"])
        if k in seen_cols:
            continue
        seen_cols.add(k)
        cols.append(c)
        if len(cols) >= 10:
            break
    body: dict[str, Any] = {"query": q, "tables": tables, "columns": cols, "platforms": list(platform_hits.values())}
    if not tables:
        body["hint"] = "No matches. Try a sensor (ATMS, IASI), platform (NOAA 20, GOES 16) or report type (ADPUPA)."
    else:
        body["next"] = "Call describe_table on a candidate, then plan_read."
    return await envelope(cat, body)


async def describe_table(cat: Catalog, table: str) -> dict[str, Any]:
    """Describe one table: what it holds, its size and span, layout, key columns and caveats.

    Args:
        cat: Catalog.
        table: Table name (data path, Iceberg name or unique message type).

    Returns:
        A summary of the table; use ``describe_columns`` for column detail.
    """
    d = await cat.table(table)
    groups = await cat.groups()
    _, loc = await cat.location()
    cols = d["columns"]
    top = [c["path"] for c in cols if "." not in c["path"]]
    ids = [c["path"] for name in ID_COLUMNS if (c := find_column(d, name))]
    code_cols = [c["path"] for c in cols if c.get("table_kind") == "code"]
    flag_cols = [c["path"] for c in cols if c.get("table_kind") == "flag"]
    issues = [i for i in await cat.known_issues() if d["table"] in i["tables"]]
    per_day = d["bytes"] / max(d["days"], 1)
    sats = sorted({(r[1], r[2]) for r in d["platforms_monthly"] if r[0] == "said"}, key=lambda x: x[1] or "")
    body = {
        "table": d["table"],
        "iceberg_name": d["iceberg_name"],
        "title": d["title"],
        "ncep_description": d["description"],
        "group": {"id": d["group"], **groups.get(d["group"], {"label": "", "blurb": ""})},
        "tank": d["tank"],
        "msg_type": d["msg_type"],
        "span": {"first_date": d["first_date"], "last_date": d["last_date"], "days_with_files": d["days"]},
        "size": {
            "rows": d["rows"],
            "files": d["files"],
            "bytes": d["bytes"],
            "human": human_bytes(d["bytes"]),
            "avg_per_day": human_bytes(per_day),
            "avg_rows_per_day": round(d["rows"] / max(d["days"], 1)),
        },
        "layout": {
            "files": "one per hour (hHH)" if d["hourly"] else "one per day",
            "path_template": d["path_template"],
            "example": f"{loc['parquet_root']}/{d['path_template'].format(date=d['last_date'])}",
            "partition": "OBS_DATE=YYYY-MM-DD (UTC day of OBS_TIME)",
        },
        "schema": {
            "n_columns": d["n_columns"],
            "top_level_columns": top,
            "content_epochs": len(d["epochs"]),
            "epoch_changes": [f"{e['first']}: {e['diff']}" for e in d["epochs"][1:]][:10],
        },
        "key_columns": {
            "time": ["OBS_TIME (timestamp, UTC)", "OBS_TIME_EPOCH (int64 seconds; use for filter pushdown)"],
            "location": ["LAT", "LON"],
            "identifiers": ids,
            "provenance": PROVENANCE,
            "code_table_columns": code_cols[:20],
            "flag_table_columns": flag_cols[:20],
        },
        "decode_decisions": [
            {k: v for k, v in x.items() if k in ("change", "mechanism", "transition_from", "note")}
            for x in d["decisions"]
        ],
        "caveats": [{"severity": i["severity"], "summary": i["summary"], "detail": i["detail"]} for i in issues],
        "decoder_versions": d["decoder_versions"],
    }
    body["access"] = access(d, loc)
    if sats:
        body["satellites"] = [{"SAID": k, "label": lbl} for k, lbl in sats]
    if d["hyperspectral"]:
        body["read_advice"] = (
            "Hyperspectral: a day can be several GB. Select only the channel fields you need and stream "
            "batches; plan_read does this for you."
        )
    return await envelope(cat, body, ["layout", "routes"])


def access(d: dict[str, Any], loc: dict[str, Any]) -> dict[str, Any]:
    """How to reach one table at a location: plain Parquet, the static Iceberg index, and Arraylake.

    Args:
        d: Per-table detail.
        loc: The location record from the manifest.

    Returns:
        One entry per access path the location offers. ``plan_read`` writes the full code.
    """
    out: dict[str, Any] = {"parquet": f"{loc['parquet_root']}/{d['table']}/OBS_DATE=YYYY-MM-DD/"}
    if loc.get("iceberg_catalog"):
        out["iceberg_static"] = {"name": d["iceberg_name"], "index": loc["iceberg_catalog"]}
    al = loc.get("arraylake") or {}
    if al.get("available"):
        ident = arraylake_identifier(al["namespace"], d["table"])
        *levels, name = ident
        out["arraylake"] = {
            "identifier": ".".join(ident),
            "catalog": {"uri": al["endpoint"], "warehouse": al["org"]},
            "pyiceberg": f"Client().get_iceberg({al['org']!r}).load_table({tuple(ident)!r})",
            "duckdb": f'al."{".".join(levels)}".{name}  -- ATTACH with SUPPORT_NESTED_NAMESPACES true',
            "spark": f"al.`{levels[0]}`.{'.'.join([*levels[1:], name])}",
            "web_app_path": "/".join(ident[1:]),
            "data_credentials": (
                "own: read data files with your own bucket credentials (see the docs page)"
                if al["data_credentials"] == "own"
                else "vended by the catalog"
            ),
            "mirrored": "yes"
            if al["coverage"] == "full"
            else "not guaranteed yet; a failed load means use the static catalog",
            "docs": "nnja://docs/access/arraylake",
        }
    out["default_iceberg_catalog"] = loc.get("default_iceberg_catalog", "static")
    return out


async def describe_columns(
    cat: Catalog,
    table: str,
    columns: list[str] | None = None,
    pattern: str | None = None,
    on_date: str | None = None,
    codes: bool = False,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    """Describe columns of a table: type, units, description, when present, and code tables.

    Args:
        cat: Catalog.
        table: Table name.
        columns: Column paths or leaf mnemonics (``LTLONH.CLATH`` or ``CLATH``).
        pattern: Glob over paths or descriptions instead, e.g. ``ATMSCH.*`` or ``*TEMPERATURE*``.
        on_date: Only columns present on this date (YYYY-MM-DD).
        codes: Include code / flag table entries.
        limit: Page size.
        offset: Page start.

    Returns:
        Column records, plus ``not_found`` with suggestions for names that didn't match.
    """
    d = await cat.table(table)
    cols = d["columns"]
    not_found: list[dict[str, Any]] = []
    if columns:
        picked = []
        for name in columns:
            c = find_column(d, name)
            if c is None:
                not_found.append({"name": name, "did_you_mean": column_suggestions(d, name)})
            elif c not in picked:
                picked.append(c)
                if c["type"].startswith("struct"):  # a struct: include its children
                    picked += [x for x in cols if x["path"].startswith(c["path"] + ".") and x not in picked]
        cols = picked
    elif pattern:
        pat = pattern.upper()
        cols = [
            c
            for c in cols
            if fnmatch.fnmatchcase(c["path"].upper(), pat) or fnmatch.fnmatchcase(c["description"].upper(), pat)
        ]
    if on_date:
        day = parse_day(on_date).isoformat()
        cols = [c for c in cols if (c["first"] or "") <= day <= (c["last"] or "9999")]

    def render(c: dict[str, Any]) -> dict[str, Any]:
        r = {k: c[k] for k in ("path", "type", "units", "description", "fxy", "first", "last", "always") if c.get(k)}
        if "[]" in c["path"]:
            r["note"] = "Inside a list of structs: select the top-level column and unnest."
        if c.get("code_table"):
            r["table_kind"] = c["table_kind"]
            r["n_codes"] = len(c["code_table"])
            if codes:
                entries = list(c["code_table"].items())
                r["codes"] = dict(entries[:300])
                if len(entries) > 300:
                    r["codes_truncated"] = len(entries) - 300
        return r

    chunk, info = page(cols, limit, offset)
    body: dict[str, Any] = {"table": d["table"], "columns": [render(c) for c in chunk], "pagination": info}
    if not_found:
        body["not_found"] = not_found
    if any(c.get("code_table") for c in chunk) and not codes:
        body["hint"] = "Pass codes=true to include code / flag table entries."
    if any(c["path"].upper().split(".")[-1] in ("SCRA",) for c in chunk) or (
        columns and any(n.upper().endswith("SCRA") for n in columns) and d["table"].startswith("iasi/")
    ):
        body["warning"] = d.get("note")
    return await envelope(cat, body, ["schema"])


def _gaps(days_present: set[str], start: date, end: date) -> list[dict[str, Any]]:
    gaps: list[list[str]] = []
    run: list[str] | None = None
    for day in days_in(start, end):
        iso = day.isoformat()
        if iso not in days_present:
            run = [iso, iso] if run is None else [run[0], iso]
        elif run is not None:
            gaps.append(run)
            run = None
    if run is not None:
        gaps.append(run)
    return [{"from": a, "to": b, "days": (date.fromisoformat(b) - date.fromisoformat(a)).days + 1} for a, b in gaps]


async def coverage(
    cat: Catalog,
    table: str | None = None,
    platform: str | None = None,
    start: str | None = None,
    end: str | None = None,
    by: str = "month",
    limit: int = 120,
    offset: int = 0,
) -> dict[str, Any]:
    """Report what exists when: row counts by period, gaps, empty days and a per-platform breakdown.

    Args:
        cat: Catalog.
        table: Table name. Optional when ``platform`` is given.
        platform: Satellite or report type: a SAID / TYP code or a label such as "NOAA 20".
        start: Window start (YYYY, YYYY-MM or YYYY-MM-DD). Default: the table's first date.
        end: Window end, inclusive. Default: the table's last date.
        by: ``year``, ``month`` or ``day``.
        limit: Page size for the series.
        offset: Page start.

    Returns:
        A series of counts plus gaps and, when a table has satellites or report types, a breakdown.
    """
    if by not in ("year", "month", "day"):
        raise ValueError("by must be 'year', 'month' or 'day'")
    if table is None and platform is None:
        raise ValueError("give a table, a platform, or both")

    plat = None
    if platform is not None:
        key = platform.strip().lower()
        plats = await cat.platforms()
        matches = [p for p in plats if key in (str(p["key"]).lower(), (p["label"] or "").lower())]
        if not matches:
            matches = [
                p
                for p in plats
                if key.replace(" ", "").replace("-", "") in (p["label"] or "").lower().replace(" ", "").replace("-", "")
            ]
        if not matches:
            labels = sorted({p["label"] for p in plats if p["label"]})
            import difflib

            raise CatalogError(
                f"No platform '{platform}'.", difflib.get_close_matches(platform, labels, n=5, cutoff=0.4)
            )
        plat = matches

    if table is None:
        assert plat is not None
        rows = []
        for p in plat:
            for t in p["tables"]:
                rows.append({"platform": p["label"], "kind": p["kind"].upper(), "key": p["key"], **t})
        rows.sort(key=lambda r: (r["first_month"], r["table"]))
        return await envelope(
            cat,
            {
                "platform": platform,
                "tables": rows,
                "next": "Call coverage with table= and platform= for a monthly series.",
            },
            ["platforms"],
        )

    d = await cat.table(table)
    s = parse_day(start) if start else date.fromisoformat(d["first_date"])
    e = parse_day(end, end=True) if end else date.fromisoformat(d["last_date"])
    if e < s:
        raise ValueError("end is before start")
    body: dict[str, Any] = {"table": d["table"], "window": [s.isoformat(), e.isoformat()], "by": by}
    notes = []

    if plat is not None:
        keys = {(p["kind"], str(p["key"])) for p in plat}
        recs = [r for r in d["platforms_monthly"] if (r[0], str(r[1])) in keys]
        if not recs:
            body["series"] = []
            body["note"] = f"Platform {platform} does not appear in {d['table']}."
            return await envelope(cat, body, ["platforms"])
        if by == "day":
            notes.append("Per-platform counts are monthly; showing months.")
        agg: dict[str, dict[str, float]] = defaultdict(lambda: {"days": 0, "rows": 0.0})
        for _kind, _key, _label, month, days, rpd in recs:
            if not (s.isoformat()[:7] <= month <= e.isoformat()[:7]):
                continue
            period = month[:4] if by == "year" else month
            agg[period]["days"] += days
            agg[period]["rows"] += days * rpd
        series = [{"period": k, "days": int(v["days"]), "rows": round(v["rows"])} for k, v in sorted(agg.items())]
        body["platform"] = {"label": recs[0][2], "kind": recs[0][0].upper(), "key": recs[0][1]}
        chunk, info = page(series, limit, offset)
        body.update(series=chunk, pagination=info)
        body["notes"] = notes + ["Platform rows are rows_per_day x days, rounded."]
        return await envelope(cat, body, ["platforms"])

    daily = await cat.daily(d["table"])
    present = {k for k in daily if s.isoformat() <= k <= e.isoformat()}
    agg2: dict[str, dict[str, int]] = defaultdict(lambda: {"days": 0, "rows": 0})
    for k in sorted(present):
        period = k[:4] if by == "year" else k[:7] if by == "month" else k
        agg2[period]["days"] += 1
        agg2[period]["rows"] += daily[k]
    series = [{"period": k, **v} for k, v in sorted(agg2.items())]
    chunk, info = page(series, limit, offset)
    lo = max(s, date.fromisoformat(d["first_date"]))
    hi = min(e, date.fromisoformat(d["last_date"]))
    gaps = _gaps(present, lo, hi) if lo <= hi else []
    empty = sorted(k for k in present if daily[k] == 0)
    body.update(
        totals={"days_with_files": len(present), "rows": sum(daily[k] for k in present)},
        series=chunk,
        pagination=info,
        gaps={
            "count": len(gaps),
            "missing_days": sum(g["days"] for g in gaps),
            "longest": sorted(gaps, key=lambda g: -g["days"])[:10],
        },
        empty_days={"count": len(empty), "dates": empty[:30]},
    )
    if s < date.fromisoformat(d["first_date"]) or e > date.fromisoformat(d["last_date"]):
        notes.append(f"The table spans {d['first_date']} .. {d['last_date']}; the window extends beyond it.")
    breakdown: dict[tuple[str, str], dict[str, Any]] = defaultdict(lambda: {"days": 0, "rows": 0.0, "label": ""})
    for kind, key, label, month, days, rpd in d["platforms_monthly"]:
        if s.isoformat()[:7] <= month <= e.isoformat()[:7]:
            b = breakdown[(kind, key)]
            b["days"] += days
            b["rows"] += days * rpd
            b["label"] = label or ""
    if breakdown:
        body["by_platform"] = sorted(
            (
                {
                    "kind": k[0].upper(),
                    "key": k[1],
                    "label": v["label"],
                    "platform_days": v["days"],
                    "rows": round(v["rows"]),
                }
                for k, v in breakdown.items()
            ),
            key=lambda r: -r["rows"],
        )[:30]
    notes.append("Day completeness (missing cycles) is not in the catalog bundle yet; gaps are days without a file.")
    body["notes"] = notes
    return await envelope(cat, body, ["availability"])


async def schema_history(cat: Catalog, table: str, column: str | None = None) -> dict[str, Any]:
    """List a table's content schema epochs and what changed at each, or one column's history.

    Args:
        cat: Catalog.
        table: Table name.
        column: Optional column path or mnemonic.

    Returns:
        Epochs with their changes, decode decisions, and reading advice for multi-epoch windows.
    """
    d = await cat.table(table)
    body: dict[str, Any] = {
        "table": d["table"],
        "epochs": [
            {"epoch": e["epoch"], "first": e["first"], "last": e["last"], "n_columns": e["n_cols"], "change": e["diff"]}
            for e in d["epochs"]
        ],
        "decode_decisions": d["decisions"],
    }
    if column:
        c = find_column(d, column)
        if c is None:
            raise CatalogError(f"No column '{column}' in {d['table']}.", column_suggestions(d, column))
        leaf = c["path"].split(".")[-1].replace("[]", "")
        body["column"] = {
            "path": c["path"],
            "present": [c["first"], c["last"]],
            "always": c["always"],
            "epochs_mentioning": [e["epoch"] for e in d["epochs"] if leaf in e["diff"]],
            "decisions_mentioning": [x["id"] for x in d["decisions"] if leaf in (x.get("change") or "")],
        }
    if len(d["epochs"]) > 1:
        body["reading_advice"] = (
            "Reads that cross an epoch see different column sets. The Iceberg route gives one union schema; "
            "with plain Parquet use DuckDB union_by_name=true or PyArrow promote_options='default'."
        )
    return await envelope(cat, body, ["schema", "routes"])


async def known_issues(
    cat: Catalog, table: str | None = None, start: str | None = None, end: str | None = None
) -> dict[str, Any]:
    """Documented caveats, optionally for one table and a date window.

    Args:
        cat: Catalog.
        table: Table name (default: all tables).
        start: Window start.
        end: Window end, inclusive.

    Returns:
        Matching caveats, warnings first.
    """
    issues = await cat.known_issues()
    if table:
        dp = (await cat.resolve(table))["table"]
        issues = [i for i in issues if dp in i["tables"] or "*" in i["tables"]]
    if start or end:
        s = parse_day(start).isoformat() if start else "0000"
        e = parse_day(end, end=True).isoformat() if end else "9999"
        issues = [i for i in issues if i["start"] <= e and i["end"] >= s]
    order = {"warning": 0, "info": 1}
    issues = sorted(issues, key=lambda i: (order.get(i["severity"], 2), i["tables"][0]))
    return await envelope(
        cat,
        {
            "issues": issues,
            "note": "Schema changes are listed by schema_history; data gaps by coverage.",
        },
        ["versions"],
    )


async def update_log(cat: Catalog, since: str, tables: list[str] | None = None) -> dict[str, Any]:
    """Appends and fixes published after a date: use it to check whether earlier results are affected.

    Args:
        cat: Catalog.
        since: Your access date (YYYY-MM-DD). Entries published after it are returned.
        tables: Optional table names to filter on.

    Returns:
        Matching update-log entries.
    """
    s = parse_day(since).isoformat()
    log = await cat.updates()
    want = {(await cat.resolve(t))["table"] for t in tables} if tables else None
    entries = [
        e
        for e in log["entries"]
        if e["published"] > s and (want is None or "*" in e["tables"] or want & set(e["tables"]))
    ]
    body: dict[str, Any] = {"since": s, "entries": entries}
    if log.get("illustrative"):
        body["warning"] = "The update log holds illustrative entries until it is published at launch."
    return await envelope(cat, body, ["versions"])
