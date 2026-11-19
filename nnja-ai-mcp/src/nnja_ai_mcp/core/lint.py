"""Static review of read code (Python or SQL). The code is parsed, never executed.

Rules target the mistakes that make NNJA-AI reads wrong or wasteful: no time window, no column
projection, private surfaces, unknown tables or columns, schema-epoch blind spots, and engine API
changes we have hit (DuckDB 2.0).
"""

from __future__ import annotations

import ast
import re
from typing import Any

from nnja_ai_mcp.core.catalog import Catalog, column_suggestions, find_column
from nnja_ai_mcp.core.common import envelope

RULES: dict[str, tuple[str, str]] = {
    "NNJA000": ("error", "Python syntax error"),
    "NNJA101": ("error", "No time window: the read scans every date of the table"),
    "NNJA102": ("warning", "No column projection: the read pulls every column"),
    "NNJA103": ("error", "Private or internal surface"),
    "NNJA104": ("error", "Unknown table path"),
    "NNJA105": ("warning", "Unknown column"),
    "NNJA106": ("error", "There is no cycle column"),
    "NNJA107": ("warning", "mtiasi IASICHN.SCRA is not stored"),
    "NNJA108": ("warning", "Hyperspectral read held in memory"),
    "NNJA109": ("warning", "Multi-date plain-Parquet read without schema reconciliation"),
    "NNJA110": ("error", "DuckDB 2.0 API change"),
    "NNJA111": ("warning", "DuckDB GCS auth via credential_chain"),
    "NNJA112": ("warning", "v1 nnja_ai SDK"),
    "NNJA113": ("error", "Hourly type read with a daily file name"),
    "NNJA114": ("info", "Filter on OBS_TIME_EPOCH for Parquet pushdown"),
    "NNJA120": ("error", "Arraylake attached in DuckDB without nested namespaces"),
    "NNJA121": ("warning", "Arraylake's credentials alone can't read the data files"),
    "NNJA122": ("error", "Arraylake identifiers are lowercase"),
    "NNJA123": ("warning", "polars scan_iceberg on tables without field IDs"),
    "NNJA124": ("warning", "Timestamp literal read in the local time zone"),
}

TABLE_PATH = re.compile(
    r"(?:data/v2/)?\b((?:amsua|amv|atms|conv|cris|geo|gps|iasi|mhs|seviri)/[A-Za-z0-9_]+(?:/[A-Za-z0-9_]+){1,2})"
    r"(?=/OBS_DATE|/\*|/?['\"]|/$|\s|$)"
)
PRIVATE = [
    (re.compile(r"_SUCCESS"), "_SUCCESS markers are not published; use coverage for day completeness."),
    (re.compile(r"\.meta\.json"), "Source sidecars are internal; use the catalog (describe_table, coverage)."),
    (
        re.compile(r"iceberg/v2/_(index|build)\b"),
        "The file index and build area are internal; use the Iceberg catalog.",
    ),
    (re.compile(r"config[_ -]?matrix", re.I), "The decode config matrix is internal."),
]


def _finding(rule: str, message: str, line: int | None = None, fix: str | None = None) -> dict[str, Any]:
    sev, title = RULES[rule]
    f: dict[str, Any] = {"rule": rule, "severity": sev, "title": title, "message": message}
    if line:
        f["line"] = line
    if fix:
        f["fix"] = fix
    return f


def _line_of(code: str, idx: int) -> int:
    return code.count("\n", 0, idx) + 1


async def review_snippet(cat: Catalog, code: str, language: str = "auto") -> dict[str, Any]:
    """Review read code for NNJA-AI pitfalls without running it.

    Args:
        cat: Catalog (to check table and column names).
        code: Python or SQL source.
        language: ``python``, ``sql`` or ``auto``.

    Returns:
        Findings (rule, severity, line, message, fix) and counts by severity.
    """
    if len(code) > 100_000:
        raise ValueError("code is longer than 100,000 characters")
    findings: list[dict[str, Any]] = []
    tree = None
    if language in ("auto", "python"):
        try:
            tree = ast.parse(code)
            language = "python"
        except SyntaxError as e:
            if language == "python":
                findings.append(_finding("NNJA000", str(e.msg), e.lineno))
            else:
                language = "sql"
    upper = code.upper()

    # Tables referenced by path.
    summaries = {t["table"]: t for t in await cat.summaries()}
    lower_map = {k.lower(): k for k in summaries}
    referenced: list[str] = []
    for m in TABLE_PATH.finditer(code):
        dp = m.group(1).rstrip("/")
        if dp.lower() in lower_map:
            referenced.append(lower_map[dp.lower()])
        elif any(k.lower().startswith(dp.lower() + "/") for k in summaries):
            continue  # a prefix such as conv/prepbufr: fine
        else:
            import difflib

            close = difflib.get_close_matches(dp, list(summaries), n=3, cutoff=0.5)
            findings.append(
                _finding(
                    "NNJA104",
                    f"'{dp}' is not a table in the catalog.",
                    _line_of(code, m.start()),
                    f"Did you mean {', '.join(close)}?" if close else "Use search to find the table.",
                )
            )
    referenced = list(dict.fromkeys(referenced))

    # Private surfaces.
    for pat, msg in PRIVATE:
        for m in pat.finditer(code):
            findings.append(_finding("NNJA103", msg, _line_of(code, m.start())))

    # Arraylake: identifiers, DuckDB ATTACH options, credentials.
    arraylake = [al for loc in (await cat.manifest())["locations"].values() if (al := loc.get("arraylake"))]
    for al in arraylake:
        ns = al["namespace"]
        for m in re.finditer(re.escape(ns) + r"""((?:\s*["'`]?\s*[.,]\s*["'`]?\s*[A-Za-z0-9_]+)+)""", code):
            parts = re.findall(r"[A-Za-z0-9_]+", m.group(1))
            line = _line_of(code, m.start())
            if any(p != p.lower() for p in parts):
                findings.append(
                    _finding(
                        "NNJA122",
                        f"'{ns}.{'.'.join(parts)}': nested namespace and table names are lowercase in Arraylake, "
                        "and the match is case-sensitive.",
                        line,
                        f"Use {ns}.{'.'.join(p.lower() for p in parts)}.",
                    )
                )
            dp = "/".join(parts).lower()
            if dp in lower_map:
                referenced.append(lower_map[dp])
            elif not any(k.lower().startswith(dp + "/") for k in summaries):
                findings.append(
                    _finding(
                        "NNJA104",
                        f"'{ns}.{'.'.join(parts)}' doesn't name a table in the catalog.",
                        line,
                        "describe_table gives each table's Arraylake identifier.",
                    )
                )
    referenced = list(dict.fromkeys(referenced))
    flat = re.sub(r"\s+", " ", upper)
    if arraylake and "ATTACH" in flat and "EARTHMOVER" in flat:
        line = _line_of(code, upper.index("ATTACH"))
        if "SUPPORT_NESTED_NAMESPACES" not in flat:
            findings.append(
                _finding(
                    "NNJA120",
                    "Without SUPPORT_NESTED_NAMESPACES, DuckDB sees only top-level namespaces, so no NNJA table.",
                    line,
                    "Add SUPPORT_NESTED_NAMESPACES true to the ATTACH options.",
                )
            )
        if any(al["data_credentials"] == "own" for al in arraylake) and "ACCESS_DELEGATION_MODE 'NONE'" not in flat:
            findings.append(
                _finding(
                    "NNJA121",
                    "The catalog's handed-out credentials cover table metadata only; scans of the data files get 403.",
                    line,
                    "ATTACH with ACCESS_DELEGATION_MODE 'none' and create a GCS secret from your own credentials.",
                )
            )
    scan = re.search(r"\.scan\(", code)
    if (
        scan
        and any(al["data_credentials"] == "own" for al in arraylake)
        and re.search(r"\bget_iceberg\(|EARTHMOVER\.IO/ICEBERG", code, re.I)
        and not re.search(r"\.io\s*=|FileIO", code)
    ):
        findings.append(
            _finding(
                "NNJA121",
                "A table loaded from Arraylake reads its data files with the catalog's credentials, which cover "
                "only table metadata, so the scan gets 403.",
                _line_of(code, scan.start()),
                "Route paths outside table.location() to your own credentials (see nnja://docs/access/arraylake), "
                "or use plan_read(..., catalog='arraylake').",
            )
        )
    if polars_scan := re.search(r"\bscan_iceberg\(", code):
        findings.append(
            _finding(
                "NNJA123",
                "pl.scan_iceberg fails on NNJA tables: their Parquet files carry no Iceberg field IDs (polars #24915).",
                _line_of(code, polars_scan.start()),
                "Scan with PyIceberg and call .to_polars().",
            )
        )
    has_tz_setting = re.search(r"SET\s+TIMEZONE", upper)
    for m in re.finditer(r"OBS_TIME\"?\s*(?:>=|<=|<|>|=|BETWEEN)\s*(TIMESTAMP(?:TZ)?)\s*'([^']*)'", upper):
        kind, value = m.group(1), m.group(2)
        if kind == "TIMESTAMP" or (not re.search(r"(\+|-)\d{2}(:?\d{2})?$|Z$", value) and not has_tz_setting):
            findings.append(
                _finding(
                    "NNJA124",
                    "OBS_TIME is UTC, but DuckDB reads this literal in the session's time zone, "
                    "which shifts the window off the UTC day.",
                    _line_of(code, m.start()),
                    "Write TIMESTAMPTZ '… +00:00', or SET TimeZone = 'UTC' first.",
                )
            )
            break

    # Time window.
    has_window = bool(re.search(r"OBS_DATE\s*=\s*['\"]?\d{4}-\d{2}-\d{2}|OBS_DATE=\d{4}", code)) or bool(
        re.search(r"OBS_TIME(_EPOCH)?\b\s*(>|<|BETWEEN|\.IS_BETWEEN|>=|<=)", upper)
        or re.search(r"(OBS_TIME|OBS_DATE)", upper)
        and re.search(r"(WHERE|FILTER|ROW_FILTER|IS_BETWEEN|>=|<=)", upper)
    )
    if (referenced or "READ_PARQUET" in upper or "SCAN_PARQUET" in upper or "ICEBERG_SCAN" in upper) and not has_window:
        findings.append(
            _finding(
                "NNJA101",
                "No OBS_DATE partition or OBS_TIME filter found.",
                fix="Read only the OBS_DATE=YYYY-MM-DD partitions you need, or filter on OBS_TIME / OBS_TIME_EPOCH.",
            )
        )

    # Projection.
    for m in re.finditer(r"SELECT\s+\*", upper):
        findings.append(
            _finding("NNJA102", "SELECT * reads every column.", _line_of(code, m.start()), "List the columns you need.")
        )
    if tree is not None:
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            fn = node.func
            name = fn.attr if isinstance(fn, ast.Attribute) else fn.id if isinstance(fn, ast.Name) else ""
            kws = {k.arg for k in node.keywords}
            if name in ("read_table", "read_parquet") and "columns" not in kws:
                findings.append(
                    _finding(
                        "NNJA102", f"{name}() without columns= reads every column.", node.lineno, "Pass columns=[...]."
                    )
                )
            receiver = fn.value.id if isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name) else ""
            if name == "to_table" and "columns" not in kws and "scan" not in receiver.lower():
                findings.append(_finding("NNJA102", "to_table() without columns=.", node.lineno, "Pass columns=[...]."))
            if name == "fetchone":
                findings.append(
                    _finding("NNJA110", "fetchone() is gone in DuckDB 2.0.", node.lineno, "Use fetchall()[0].")
                )
            if name == "arrow" and not node.args:
                findings.append(
                    _finding(
                        "NNJA110",
                        ".arrow() returns a RecordBatchReader in DuckDB 2.0.",
                        node.lineno,
                        "Use .to_arrow_table() for a table.",
                    )
                )
        if "scan_parquet" in code and ".select(" not in code:
            findings.append(
                _finding("NNJA102", "scan_parquet without .select(...).", fix="Select columns before collect().")
            )
        for node in ast.walk(tree):
            if isinstance(node, ast.Import | ast.ImportFrom):
                mods = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""]
                if any(m == "nnja_ai" or m.startswith("nnja_ai.") for m in mods):
                    findings.append(
                        _finding(
                            "NNJA112",
                            "The v1 nnja_ai SDK reads the v1 archive, not v2.",
                            node.lineno,
                            "Use plan_read for v2 reads until the v2 SDK ships.",
                        )
                    )

    if re.search(r"credential_chain", code) and re.search(r"gcs|gs://", code, re.I):
        findings.append(
            _finding(
                "NNJA111",
                "credential_chain looks for AWS credentials in DuckDB 2.0.",
                fix="CREATE SECRET (TYPE gcs, BEARER_TOKEN '<token from google.auth>').",
            )
        )

    # Cycle, SCRA.
    for m in re.finditer(r"""["'\s.(]CYCLE["'\s)=,]""", upper if "SRC_FILENAME" not in upper else ""):
        findings.append(
            _finding(
                "NNJA106",
                "No CYCLE column exists.",
                _line_of(code, m.start()),
                r"Parse it from SRC_FILENAME: regexp_extract(SRC_FILENAME, '\.(t\d{2}z)\.', 1).",
            )
        )
        break
    hyper = [t for t in referenced if summaries[t]["hyperspectral"]]
    if any(t.startswith("iasi/") for t in referenced) and "SCRA" in upper:
        findings.append(
            _finding("NNJA107", "IASICHN.SCRA is not stored.", fix="SCRA = round(SRAD x 10^CHSF) per band.")
        )
    whole = re.search(r"read_all\(|\.read_table\(|\.to_table\(|\.collect\(\)|\.df\(\)|to_pandas\(", code)
    streams = re.search(r"to_batches|iter_batches|sink_parquet|COPY\s*\(|to_arrow_batch_reader", code, re.I)
    if hyper and whole and not streams:
        findings.append(
            _finding(
                "NNJA108",
                f"{', '.join(hyper)}: a day can be several GB; reading it whole may exhaust memory.",
                fix="Stream batches (to_batches / sink_parquet / COPY TO) and select only the channel fields.",
            )
        )
    for t in referenced:
        if summaries[t]["hourly"]:
            base = f"{summaries[t]['tank'].split('/')[-1]}.{summaries[t]['msg_type']}.parquet"
            if base in code:
                findings.append(
                    _finding(
                        "NNJA113",
                        f"{t} is written one file per hour ({base.replace('.parquet', '.hHH.parquet')}).",
                        _line_of(code, code.index(base)),
                        "Use a *.parquet glob in the OBS_DATE folder.",
                    )
                )

    # Multi-date plain Parquet reads.
    # Globs over dates: OBS_DATE=2019-*, a ** recursion, or a bare /*/ partition wildcard.
    multi = re.search(r"OBS_DATE=[\d-]*\*|/\*\*/|/\*/", code)
    if multi and "read_parquet" in code.lower() and "union_by_name" not in code.lower():
        multi_epoch = [t for t in referenced if summaries[t]["n_epochs"] > 1]
        if multi_epoch:
            findings.append(
                _finding(
                    "NNJA109",
                    f"{', '.join(multi_epoch)} changed schema over time; a multi-date glob can fail or drop columns.",
                    _line_of(code, multi.start()),
                    "Add union_by_name = true, or use the Iceberg route (one union schema).",
                )
            )
    if (
        re.search(r"\bOBS_TIME\b\s*(>=|>|<|<=|BETWEEN)", upper)
        and "ICEBERG" not in upper
        and "OBS_TIME_EPOCH" not in upper
    ):
        findings.append(
            _finding(
                "NNJA114",
                "Filters on OBS_TIME work, but OBS_TIME_EPOCH (int64 seconds) pushes down reliably in every engine.",
            )
        )

    # Unknown columns, when exactly one table is referenced.
    checked_columns: list[str] = []
    if len(referenced) == 1 and tree is not None:
        d = await cat.table(referenced[0])
        names = _column_literals(tree)
        for name, line in names:
            if name in ("OBS_DATE", "cycle") or name.lower() == "cycle":
                continue
            checked_columns.append(name)
            if find_column(d, name) is None and not any(c["path"].upper() == name.upper() for c in d["columns"]):
                sugg = column_suggestions(d, name)
                findings.append(
                    _finding(
                        "NNJA105",
                        f"'{name}' is not a column of {d['table']}.",
                        line,
                        f"Did you mean {', '.join(sugg)}?" if sugg else "describe_columns lists the columns.",
                    )
                )

    order = {"error": 0, "warning": 1, "info": 2}
    findings.sort(key=lambda f: (order[f["severity"]], f.get("line") or 0))
    counts = {s: sum(f["severity"] == s for f in findings) for s in order}
    return await envelope(
        cat,
        {
            "language": language,
            "tables_referenced": referenced,
            "columns_checked": checked_columns,
            "findings": findings,
            "counts": counts,
            "ok": counts["error"] == 0,
            "executed": False,
        },
        ["routes"],
    )


def _column_literals(tree: ast.AST) -> list[tuple[str, int]]:
    """String literals used as column names: pl.col("X"), ds.field("X"), columns=[...], select("X")."""
    out: list[tuple[str, int]] = []

    def strs(nodes: list[ast.expr]) -> list[tuple[str, int]]:
        res = []
        for n in nodes:
            if isinstance(n, ast.Constant) and isinstance(n.value, str):
                res.append((n.value, n.lineno))
            elif isinstance(n, ast.List | ast.Tuple):
                res += strs(list(n.elts))
        return res

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        fn = node.func
        name = fn.attr if isinstance(fn, ast.Attribute) else fn.id if isinstance(fn, ast.Name) else ""
        if name in ("col", "field") and node.args:
            parts = strs(node.args)
            if parts:
                out.append((".".join(p for p, _ in parts), parts[0][1]))
        elif name == "select":
            out += strs(node.args)
        for k in node.keywords:
            if k.arg == "columns":
                out += strs([k.value])
                if isinstance(k.value, ast.Dict):
                    out += strs([v for v in k.value.keys if v is not None])
    return [(n, ln) for n, ln in out if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.\[\]]*", n)]
