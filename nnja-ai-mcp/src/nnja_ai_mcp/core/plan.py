"""The planner: turn a read intent into a Plan (D0) and a runnable script.

A Plan says exactly what to read: which partitions or Iceberg table, which columns, which filters,
roughly how much data, and what to watch out for. The renderer (``render.py``) turns it into a
self-contained PEP 723 script for the chosen engine. Nothing here reads the data.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import Any

from nnja_ai_mcp import __version__
from nnja_ai_mcp.core.catalog import Catalog, CatalogError, arraylake_identifier, column_suggestions, find_column
from nnja_ai_mcp.core.common import envelope, human_bytes, parse_window
from nnja_ai_mcp.core.discover import ID_COLUMNS
from nnja_ai_mcp.core.render import render_script

PLAN_SCHEMA_VERSION = 1
ROUTES = ("auto", "parquet", "iceberg")
CATALOGS = ("static", "arraylake")
ENGINES = {"parquet": ("duckdb", "polars", "pyarrow"), "iceberg": ("duckdb", "pyiceberg")}
OUTPUTS = ("dataframe", "arrow", "parquet")
VIRTUAL = {"cycle": "Cycle (t00z..t18z), parsed from SRC_FILENAME."}
# `auto` uses plain Parquet up to this many days when the window stays in one schema epoch.
PARQUET_MAX_DAYS = 31
# Above this estimate, in-memory outputs get a warning and streaming to Parquet is suggested.
LARGE_BYTES = 2e9


def _resolve_columns(d: dict[str, Any], names: list[str] | None) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Resolve requested names to selectable columns.

    Returns:
        (selections, virtual columns, notes). A selection is ``{"path", "select", "leaves"}`` where
        ``select`` is the path engines project: the column itself, or its top-level list column when
        the path goes through a list of structs.

    Raises:
        CatalogError: If any name is not a column of the table.
    """
    if not names:
        names = ["OBS_TIME", "LAT", "LON"] + [c["path"] for n in ID_COLUMNS[:2] if (c := find_column(d, n))][:1]
        defaulted = True
    else:
        defaulted = False
    cols = d["columns"]
    sel: list[dict[str, Any]] = []
    virtual: list[str] = []
    notes: list[str] = []
    missing: list[str] = []
    for name in names:
        if name.lower() in VIRTUAL:
            virtual.append(name.lower())
            continue
        c = find_column(d, name)
        if c is None:
            missing.append(name)
            continue
        path = c["path"]
        select = path.split("[]")[0] if "[]" in path else path
        if select != path:
            notes.append(f"{path} is inside a list of structs; selecting {select} (unnest it after reading).")
        leaves = sum(
            1
            for x in cols
            if (x["path"] == select or x["path"].startswith(select + ".") or x["path"].startswith(select + "[]."))
            and not x["type"].startswith("struct")
            and not x["type"].startswith("list<struct")
        )
        if not any(s["select"] == select for s in sel):
            sel.append({"path": path, "select": select, "leaves": max(leaves, 1), "type": c["type"]})
    if missing:
        sugg = sorted({s for m in missing for s in column_suggestions(d, m)})
        msg = f"Not columns of {d['table']}: {', '.join(missing)}."
        if any(m.upper().endswith("SCRA") for m in missing) and d.get("note"):
            msg += " " + d["note"]
        raise CatalogError(msg, sugg)
    if defaulted:
        notes.append(
            "No columns given: defaulted to time, location and identifier. Pass columns= to choose; "
            "describe_columns lists them."
        )
    return sel, virtual, notes


def _platform_filter(d: dict[str, Any], platforms: list[str]) -> tuple[dict[str, Any] | None, list[str]]:
    """Map platform names or codes onto an ``IN`` filter on the table's SAID or TYP column."""
    recs = {(r[0], str(r[1])): (r[2] or "") for r in d["platforms_monthly"]}
    if not recs:
        raise CatalogError(f"{d['table']} has no satellite or report-type breakdown to filter on.")
    picked: dict[str, list[int]] = {}
    labels: list[str] = []
    for p in platforms:
        key = str(p).strip().lower()
        norm = key.replace(" ", "").replace("-", "")
        hit = [
            (k, lbl)
            for k, lbl in recs.items()
            if key == k[1].lower()
            or key == lbl.lower()
            or (norm and norm == lbl.lower().replace(" ", "").replace("-", ""))
        ]
        if not hit:
            raise CatalogError(
                f"Platform '{p}' does not appear in {d['table']}.",
                sorted({f"{lbl} ({k[1]})" for k, lbl in recs.items() if lbl})[:12],
            )
        for (kind, code), lbl in hit:
            picked.setdefault(kind, []).append(int(code))
            labels.append(lbl or code)
    if len(picked) > 1:
        raise CatalogError("Mixing satellite (SAID) and report-type (TYP) filters isn't supported in one read.")
    kind, values = next(iter(picked.items()))
    col = find_column(d, "SAID" if kind == "said" else "TYP")
    if col is None:
        raise CatalogError(f"{d['table']} has no {kind.upper()} column.")
    notes = []
    if "[]" in col["path"]:
        notes.append(f"{col['path']} is inside a list; filter after reading.")
        return None, notes
    return {"column": col["path"], "values": sorted(set(values)), "labels": sorted(set(labels))}, notes


async def plan_read(
    cat: Catalog,
    tables: list[str],
    start: str,
    end: str,
    columns: list[str] | None = None,
    bbox: list[float] | None = None,
    platforms: list[str] | None = None,
    route: str = "auto",
    engine: str | None = None,
    output: str = "dataframe",
    location: str | None = None,
    catalog: str | None = None,
) -> dict[str, Any]:
    """Plan a read and render it as a runnable script.

    Args:
        cat: Catalog.
        tables: One or more table names.
        start: Window start, a date (YYYY-MM-DD) or datetime (YYYY-MM-DDTHH:MM).
        end: Window end. A date includes its whole day; a datetime is exclusive.
        columns: Column paths or mnemonics to read, plus ``cycle`` for the derived cycle.
            Applies to every table. Default: time, location and an identifier.
        bbox: ``[west, south, east, north]`` in degrees, on LAT / LON. ``west > east`` crosses
            the antimeridian.
        platforms: Satellites or report types (SAID / TYP codes or labels such as "NOAA 20").
        route: ``auto``, ``parquet`` or ``iceberg``.
        engine: ``duckdb`` (default), ``polars`` or ``pyarrow`` for Parquet; ``duckdb`` or
            ``pyiceberg`` for Iceberg.
        output: ``dataframe``, ``arrow`` or ``parquet`` (stream to files under ``out/``).
        location: Data location (default: the catalog's default).
        catalog: Iceberg catalog: ``static`` (the tables.json index) or ``arraylake`` (Earthmover's
            Iceberg REST catalog, tables addressed by name). Default: the location's default.
            Asking for ``arraylake`` with ``route='auto'`` picks the Iceberg route.

    Returns:
        ``plan`` (the D0 Plan), ``script`` (a PEP 723 script) and ``script_filename``.

    Raises:
        CatalogError: Unknown tables, columns or platforms (with close matches).
        ValueError: Invalid arguments.
    """
    if not tables:
        raise ValueError("give at least one table")
    if route not in ROUTES:
        raise ValueError(f"route must be one of {ROUTES}")
    if catalog not in (None, *CATALOGS):
        raise ValueError(f"catalog must be one of {CATALOGS}")
    if catalog and route == "parquet":
        raise ValueError("catalog applies to the Iceberg route; use route='iceberg' or 'auto'")
    if output not in OUTPUTS:
        raise ValueError(f"output must be one of {OUTPUTS}")
    if bbox is not None:
        if len(bbox) != 4:
            raise ValueError("bbox is [west, south, east, north]")
        w, s_, e_, n = bbox
        if not (-90 <= s_ < n <= 90 and -180 <= w <= 180 and -180 <= e_ <= 180):
            raise ValueError("bbox needs -180 <= west/east <= 180 and -90 <= south < north <= 90")
    t0, t1 = parse_window(start, end)
    loc_name, loc = await cat.location(location)
    manifest = await cat.manifest()
    issues = await cat.known_issues()

    reads: list[dict[str, Any]] = []
    plan_warnings: list[str] = []
    max_days = 0
    max_epochs = 0
    any_hyper = False
    for name in tables:
        d = await cat.table(name)
        first = datetime.fromisoformat(d["first_date"])
        last = datetime.fromisoformat(d["last_date"]) + timedelta(days=1)
        lo, hi = max(t0, first), min(t1, last)
        if lo >= hi:
            raise ValueError(f"{d['table']} has no data in the window; it spans {d['first_date']} .. {d['last_date']}")
        warnings: list[str] = []
        if lo > t0 or hi < t1:
            warnings.append(f"Window clipped to the table's span {d['first_date']} .. {d['last_date']}.")
        sel, virtual, notes = _resolve_columns(d, columns)
        warnings += notes

        days = [
            (lo.date() + timedelta(days=i))
            for i in range((hi - timedelta(microseconds=1)).date().toordinal() - lo.date().toordinal() + 1)
        ]
        daily = await cat.daily(d["table"])
        present = [x for x in days if x.isoformat() in daily]
        empty = [x.isoformat() for x in present if daily[x.isoformat()] == 0]
        missing = len(days) - len(present)
        if missing:
            warnings.append(f"{missing} of {len(days)} days in the window have no file (see coverage).")
        if empty:
            warnings.append(
                f"{len(empty)} days have empty files: {', '.join(empty[:5])}{' …' if len(empty) > 5 else ''}."
            )
        partial = lo.time() != datetime.min.time() or hi.time() != datetime.min.time()

        epochs = [e for e in d["epochs"] if e["first"] <= days[-1].isoformat() and e["last"] >= days[0].isoformat()]
        if len(epochs) > 1:
            warnings.append(
                f"Crosses {len(epochs)} schema epochs: "
                + "; ".join(f"{e['first']}: {e['diff']}" for e in epochs[1:])[:600]
            )
        for c in sel:
            col = next(x for x in d["columns"] if x["path"] == c["path"])
            if (col["last"] or "9999") < days[0].isoformat() or (col["first"] or "0000") > days[-1].isoformat():
                warnings.append(f"{c['path']} is not present in this window (present {col['first']} .. {col['last']}).")
            elif not col["always"] and len(epochs) > 1:
                warnings.append(f"{c['path']} is present only {col['first']} .. {col['last']}; null elsewhere.")
        if any(c["path"].endswith("SCRA") for c in sel) and d.get("note"):
            warnings.append(d["note"])
        for i in issues:
            if d["table"] in i["tables"] and i["start"] <= days[-1].isoformat() and i["end"] >= days[0].isoformat():
                warnings.append(f"[{i['severity']}] {i['detail']}")

        ids: dict[str, Any] | None = None
        id_notes: list[str] = []
        if platforms:
            ids, id_notes = _platform_filter(d, platforms)
            warnings += id_notes

        # Estimate: rows from daily counts (scaled for partial days), bytes by the selected share of leaves.
        rows = sum(daily.get(x.isoformat(), 0) for x in days)
        if partial:
            rows = round(rows * (hi - lo).total_seconds() / (len(days) * 86400))
        leaf_share = min(1.0, (sum(c["leaves"] for c in sel) + (1 if virtual else 0)) / max(d["n_leaf_columns"], 1))
        nbytes = d["bytes"] / max(d["rows"], 1) * rows * leaf_share
        est = {
            "rows": rows,
            "bytes": round(nbytes),
            "human": human_bytes(nbytes),
            "files": len(present) * (24 if d["hourly"] else 1),
            "method": "rows from daily counts; bytes = table bytes/row x rows x selected share of leaf columns",
            "confidence": "rough (no per-column sizes yet)",
        }
        if ids:
            est["note"] = "Before the platform filter; the filter reduces rows read only where row-group stats allow."
        if d["hourly"]:
            est["files"] = f"up to {len(present) * 24} (hourly)"

        reads.append(
            {
                "table": d["table"],
                "iceberg_name": d["iceberg_name"],
                "slug": d["slug"],
                "hyperspectral": d["hyperspectral"],
                "columns": [c["select"] for c in sel],
                "virtual_columns": virtual,
                "window": {"start": lo.isoformat(), "end": hi.isoformat(), "partial_days": partial},
                "start_epoch": int(lo.replace(tzinfo=UTC).timestamp()),
                "end_epoch": int(hi.replace(tzinfo=UTC).timestamp()),
                "bbox": bbox,
                "id_filter": ids,
                "partitions": [
                    f"{loc['parquet_root']}/{d['table']}/OBS_DATE={x.isoformat()}/*.parquet" for x in present
                ],
                "epochs_crossed": [e["epoch"] for e in epochs],
                "estimate": est,
                "warnings": warnings,
            }
        )
        max_days = max(max_days, len(days))
        max_epochs = max(max_epochs, len(epochs))
        any_hyper = any_hyper or d["hyperspectral"]

    # Route and engine.
    if route == "auto":
        if catalog == "arraylake":
            chosen, reason = "iceberg", "the Arraylake catalog serves Iceberg tables"
        elif engine in ("polars", "pyarrow"):
            chosen, reason = "parquet", f"{engine} reads plain Parquet"
        elif engine == "pyiceberg":
            chosen, reason = "iceberg", "pyiceberg reads Iceberg"
        elif max_days <= PARQUET_MAX_DAYS and max_epochs <= 1:
            chosen, reason = "parquet", f"{max_days} day(s) in one schema epoch: plain Parquet is simplest"
        else:
            why = f"{max_days} days" if max_days > PARQUET_MAX_DAYS else f"{max_epochs} schema epochs"
            chosen, reason = "iceberg", f"{why}: Iceberg gives one union schema and OBS_TIME file pruning"
    else:
        chosen, reason = route, "requested"
    engine = engine or "duckdb"
    if engine not in ENGINES[chosen]:
        raise ValueError(f"engine '{engine}' isn't offered for the {chosen} route; use one of {ENGINES[chosen]}")
    ice_catalog = await cat.iceberg_catalog(loc, catalog) if chosen == "iceberg" else None
    arraylake = loc["arraylake"] if ice_catalog == "arraylake" else None
    if arraylake:
        for r in reads:
            r["arraylake_identifier"] = arraylake_identifier(arraylake["namespace"], r["table"])
    if chosen == "parquet" and max_days > 366:
        plan_warnings.append(f"{max_days} days on plain Parquet lists every partition; the Iceberg route is better.")
    if chosen == "parquet" and max_epochs > 1:
        if engine == "duckdb":
            plan_warnings.append("Crossing schema epochs on Parquet: the script uses union_by_name=true.")
        else:
            plan_warnings.append(
                f"Crossing schema epochs on Parquet with {engine}: columns that come and go may fail to read. "
                "Prefer route='iceberg' or engine='duckdb'."
            )
    total = sum(r["estimate"]["bytes"] for r in reads)
    if output != "parquet" and (total > LARGE_BYTES or any_hyper):
        plan_warnings.append(
            f"Estimated {human_bytes(total)}"
            + (" of hyperspectral data" if any_hyper else "")
            + ": consider output='parquet', which streams batches to disk instead of holding everything in memory."
        )
    if ice_catalog == "static":
        plan_warnings.append(
            "The Iceberg route looks up the table's current metadata file in the catalog index at run time; "
            "it has not been verified end to end against the dev bucket yet."
        )
    if arraylake:
        if arraylake["coverage"] != "full":
            plan_warnings.append(
                "Arraylake does not mirror every table yet. If the script reports a missing table, "
                "re-plan with catalog='static'."
            )
        if arraylake["data_credentials"] == "own":
            plan_warnings.append(
                "Arraylake's handed-out credentials cover only table metadata, so the script reads the data "
                "files with your own Google credentials as well as an Arraylake token "
                "(ARRAYLAKE_TOKEN or `arraylake auth login`)."
            )

    intent = {
        "tables": [r["table"] for r in reads],
        "start": start,
        "end": end,
        "columns": columns,
        "bbox": bbox,
        "platforms": platforms,
        "route": chosen,
        "catalog": ice_catalog,
        "engine": engine,
        "output": output,
        "location": loc_name,
    }
    catalog_as_of = manifest["catalog_as_of"]
    plan_id = hashlib.sha256(json.dumps([intent, catalog_as_of], sort_keys=True).encode()).hexdigest()[:12]
    plan = {
        "plan_schema_version": PLAN_SCHEMA_VERSION,
        "plan_id": plan_id,
        "generated_by": f"nnja-ai-mcp {__version__}",
        "catalog_as_of": catalog_as_of,
        "contract_version": manifest["contract_version"],
        "intent": intent,
        "location": {"name": loc_name, "parquet_root": loc["parquet_root"], "auth": loc["auth"]},
        "route": chosen,
        "route_reason": reason,
        "iceberg_catalog": (
            None
            if ice_catalog is None
            else {"name": "static", "index": loc["iceberg_catalog"]}
            if ice_catalog == "static"
            else {"name": "arraylake", **{k: arraylake[k] for k in ("org", "namespace", "endpoint")}}
        ),
        "engine": engine,
        "output": output,
        "reads": reads,
        "estimate_total": {
            "bytes": total,
            "human": human_bytes(total),
            "rows": sum(r["estimate"]["rows"] for r in reads),
        },
        "warnings": plan_warnings,
        "reproducibility": (
            "Record the date you run the script (your access date). Fixes overwrite data in place; "
            "update_log(since=<access date>) shows later changes to these tables."
        ),
    }
    script = render_script(plan, loc)
    # Keep responses bounded: long partition lists are in the script, not repeated in the plan.
    for r in plan["reads"]:
        if len(r["partitions"]) > 5:
            r["partitions"] = r["partitions"][:3] + [f"… {len(r['partitions']) - 3} more (listed in the script)"]
    if chosen == "iceberg":
        for r in plan["reads"]:
            r.pop("partitions")
    return await envelope(
        cat,
        {
            "plan": plan,
            "script_filename": f"nnja_read_{plan_id}.py",
            "script": script,
            "run": f"uv run nnja_read_{plan_id}.py",
            "next": "Run review_snippet on any edits before running the script.",
        },
        ["routes", "arraylake"] if arraylake else ["routes"],
    )
