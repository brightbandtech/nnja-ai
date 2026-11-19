"""Build the catalog bundle the server answers from.

The bundle is a directory of small JSON files, built from public catalog artifacts. Today the
source is the docs-demo build (brightband-core ``experimental/daniel/nnja-docs-demo``). At launch
the same layout is published next to the data, and the docs site shares it.

Layout (``BUNDLE_VERSION`` 1)::

    manifest.json        catalog_as_of, data locations, contract version
    tables.json          one summary per table, plus the group labels
    tables/<slug>.json   per-table detail: columns, epochs, decode decisions, monthly availability,
                         per-platform and per-station monthly counts
    daily/<slug>.json    daily row counts ({"d": [...], "n": [...]})
    search_index.json    column paths/descriptions and platform labels per table, plus aliases
    platforms.json       every satellite / report type, with the tables it appears in
    known_issues.json    documented caveats
    updates.json         the update log
    docs/<section>/<page>.md

Only public surfaces go in (brightband-core #1519): no config matrix, source sidecars, ``_SUCCESS``
markers or file index, and no internal tracker references.

Standard library only, so it runs anywhere the server runs.
"""

from __future__ import annotations

import json
import re
import shutil
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nnja_ai_mcp import arraylake_doc

BUNDLE_VERSION = 1

# Data locations. The public NODD / R2 locations are listed so that plans can name them, but they
# stay unavailable until the archive is promoted (BB-598).
LOCATIONS: dict[str, dict[str, Any]] = {
    "dev": {
        "available": True,
        "description": "Brightband dev bucket (private; needs Google credentials with read access)",
        "parquet_root": "gs://bb-nnja-ai-dev-v2/data/v2",
        "iceberg_catalog": "gs://bb-nnja-ai-dev-v2/iceberg/v2/tables.json",
        "auth": "google",
        # Arraylake mirrors the Iceberg tables as nested namespaces (see core.catalog.arraylake_identifier).
        # Names and coverage can change: edit this block and rebuild the bundle; no code change is needed.
        "arraylake": {
            "available": True,
            "org": "brightband",
            "namespace": "nnja-ai-v2",
            "endpoint": "https://api.earthmover.io/iceberg",
            "min_client_version": "1.9",
            # "own": vended credentials cover only each table's metadata, so data files are read with the
            # caller's own bucket credentials. Switch to "vended" once Arraylake's credentials cover them.
            "data_credentials": "own",
            # "partial": some tables are not mirrored yet; "full": every catalog table is.
            "coverage": "partial",
        },
        # Which Iceberg catalog plan_read uses when none is requested: "static" (tables.json) or "arraylake".
        "default_iceberg_catalog": "static",
    },
    "nodd": {
        "available": False,
        "description": "NOAA Open Data Dissemination bucket (public, anonymous). Not published yet.",
        "parquet_root": None,
        "iceberg_catalog": None,
        "auth": "anonymous",
        "arraylake": None,
        "default_iceberg_catalog": "static",
    },
}
DEFAULT_LOCATION = "dev"

# Types written as one file per hour (docs: Archive layout).
HOURLY_GROUPS = {"iasi", "cris"}
HOURLY_TANKS = {"gsrasr"}
# Types that need streaming reads (docs: Choose a route).
HYPERSPECTRAL_GROUPS = {"iasi", "cris"}

# Curated search aliases: words users say, mapped onto data paths by regular expression.
ALIASES: list[tuple[str, list[str]]] = [
    (r"^conv/prepbufr/ADPUPA$", ["radiosonde", "sonde", "raob", "upper air", "balloon", "pibal", "dropsonde"]),
    (r"^conv/convbufr/adpupa/NC00200[1-5]$", ["radiosonde", "sonde", "raob", "upper air", "balloon"]),
    (r"^conv/convbufr/adpupa/NC004005$", ["aircraft", "recon", "dropsonde"]),
    (r"^conv/prepbufr/ADPSFC$", ["surface", "synop", "metar", "land station", "station"]),
    (r"^conv/convbufr/adpsfc/", ["surface", "synop", "metar", "land station", "station"]),
    (r"^conv/prepbufr/SFCSHP$", ["ship", "buoy", "marine", "ocean", "sea surface"]),
    (r"^conv/convbufr/sfcshp/", ["ship", "buoy", "marine", "ocean", "sea surface"]),
    (r"^conv/prepbufr/AIRC(FT|AR)$", ["aircraft", "amdar", "acars", "airplane", "aircraft report"]),
    (r"^conv/prepbufr/SATWND$", ["wind", "satellite wind", "amv", "atmospheric motion vector"]),
    (r"^amv/", ["wind", "satellite wind", "amv", "atmospheric motion vector", "cloud drift"]),
    (r"^conv/prepbufr/PROFLR$", ["profiler", "wind profiler"]),
    (r"^conv/prepbufr/VADWND$", ["radar", "vad", "nexrad", "doppler"]),
    (r"^conv/prepbufr/MSONET$", ["mesonet"]),
    (r"^conv/prepbufr/RASSDA$", ["rass", "virtual temperature", "profiler"]),
    (r"^conv/prepbufr/SFCBOG$", ["bogus", "paobs"]),
    (r"^conv/prepbufr/SYNDAT$", ["tropical cyclone", "hurricane", "synthetic", "tcvitals"]),
    (r"^conv/prepbufr/(ASCATW|QKSWND|WDSATR|SPSSMI)$", ["scatterometer", "ocean surface wind", "satellite wind"]),
    (r"^conv/convbufr/ascat[tw]/", ["scatterometer", "ascat", "ocean surface wind"]),
    (r"^conv/prepbufr/QKSWND$", ["quikscat"]),
    (r"^conv/prepbufr/WDSATR$", ["windsat"]),
    (r"^conv/prepbufr/SPSSMI$", ["ssmi", "ssm/i"]),
    (r"^gps/", ["gnss", "gps", "radio occultation", "ro", "bending angle", "refractivity", "cosmic"]),
    (r"^(atms|amsua|mhs)/", ["microwave", "sounder", "brightness temperature", "radiance"]),
    (r"^(iasi|cris)/", ["hyperspectral", "infrared", "sounder", "radiance", "spectrum"]),
    (r"^(geo|seviri)/", ["geostationary", "imager", "radiance", "infrared"]),
    (r"^geo/gsrasr/", ["goes", "abi", "all-sky"]),
    (r"^geo/ahicsr/", ["himawari", "ahi", "clear-sky"]),
    (r"^seviri/", ["meteosat", "seviri"]),
]

# Primary tables: where an alias names several tables, the one to try first. For conventional
# observations that is the PREPBUFR subset (as assimilated, with QC marks); the native convbufr
# tanks hold the same reports split by message type, before QC.
PRIMARY: list[tuple[str, list[str]]] = [
    (r"^conv/prepbufr/ADPUPA$", ["radiosonde", "sonde", "raob", "upper air", "balloon"]),
    (r"^conv/prepbufr/ADPSFC$", ["surface", "synop", "metar", "land station", "station"]),
    (r"^conv/prepbufr/SFCSHP$", ["ship", "buoy", "marine", "ocean", "sea surface"]),
    (r"^conv/prepbufr/AIRC(FT|AR)$", ["aircraft", "amdar", "acars", "airplane", "aircraft report"]),
    (r"^conv/prepbufr/ASCATW$", ["scatterometer", "ocean surface wind"]),
]

DOC_SECTIONS = ("get-started", "archive", "explore")


def slug(data_path: str) -> str:
    """Return the file slug for a data path (``atms/atms/NC021203`` -> ``atms-atms-nc021203``).

    Args:
        data_path: Table data path.

    Returns:
        Lower-case, dash-separated slug.
    """
    return data_path.replace("/", "-").lower()


def _read(path: Path) -> Any:
    with path.open() as f:
        return json.load(f)


def _write(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)


def _is_hourly(group: str, tank: str) -> bool:
    return group in HOURLY_GROUPS or tank.split("/")[-1] in HOURLY_TANKS


def _file_glob(data_path: str, tank: str, msg_type: str, hourly: bool) -> str:
    base = tank.split("/")[-1]
    return f"{base}.{msg_type}.h*.parquet" if hourly else f"{base}.{msg_type}.parquet"


def _public_decision(d: dict[str, Any]) -> dict[str, Any]:
    """Keep the reader-facing fields of a decode decision; drop internal refs and work notes."""

    def iso(v: str | None) -> str | None:
        if v and re.fullmatch(r"\d{8}", v):
            return f"{v[:4]}-{v[4:6]}-{v[6:]}"
        return v

    return {
        "id": d.get("id"),
        "change": d.get("change"),
        "mechanism": d.get("mechanism"),
        "status": d.get("status"),
        "note": d.get("note"),
        "transition_from": iso(d.get("to_from")),
        "transition_until": iso(d.get("to_until")),
        "decided": d.get("decided"),
    }


def _mdx_to_markdown(text: str) -> tuple[str, str]:
    """Convert a Starlight MDX page to plain Markdown.

    Args:
        text: MDX source.

    Returns:
        (title, markdown body).
    """
    title = ""
    m = re.match(r"^---\n(.*?)\n---\n", text, re.S)
    if m:
        t = re.search(r"^title:\s*(.+)$", m.group(1), re.M)
        title = t.group(1).strip().strip("'\"") if t else ""
        text = text[m.end() :]
    text = re.sub(r"^import .*?;\s*$", "", text, flags=re.M)
    text = re.sub(r'<Aside[^>]*title="([^"]*)"[^>]*>', r"**\1.**", text)
    text = re.sub(r"<Aside[^>]*>", "", text)
    text = re.sub(r'<TabItem label="([^"]*)">', r"**\1**", text)
    text = re.sub(r"</?(Aside|Tabs|TabItem)[^>]*>", "", text)
    text = re.sub(r"<[A-Z][A-Za-z]*[^>]*/>", "", text)  # self-closing components (charts, tables)
    text = re.sub(r"\]\(\.\./\.\./([a-z-]+)/([a-z-]+)/\)", r"](nnja://docs/\1/\2)", text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip() + "\n"
    return title, f"# {title}\n\n{text}" if title else text


def _column_record(c: dict[str, Any]) -> dict[str, Any]:
    units = c.get("units") or ""
    rec: dict[str, Any] = {
        "path": c["path"],
        "type": c["type"],
        "units": units,
        "description": c.get("description") or "",
        "fxy": c.get("fxy") or "",
        "first": c.get("first"),
        "last": c.get("last"),
        "always": bool(c.get("always")),
    }
    if c.get("code_table"):
        rec["code_table"] = c["code_table"]
        rec["table_kind"] = "flag" if "FLAG" in units.upper() else "code"
    return rec


def build_bundle(docs_demo: Path, out: Path, tables: list[str] | None = None) -> dict[str, Any]:
    """Build a catalog bundle from the docs-demo build.

    Args:
        docs_demo: Root of the docs-demo project (has ``build/`` and ``public/assets/data/``).
        out: Output directory. Replaced if it exists.
        tables: Optional data paths to include (default: all). Used for test fixtures.

    Returns:
        The manifest that was written.

    Raises:
        FileNotFoundError: If an expected input is missing.
    """
    build = docs_demo / "build"
    pub = docs_demo / "public" / "assets" / "data"
    site = _read(docs_demo / "src" / "data" / "site.json")
    inv_tables = _read(build / "inventory" / "tables.json")
    monthly = _read(build / "inventory" / "availability_monthly.json")
    platform_monthly = _read(pub / "platform_monthly.json")
    stations_monthly = _read(pub / "stations_monthly.json")

    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)

    groups = {k: {"label": v["label"], "blurb": v["blurb"]} for k, v in site["groups"].items()}
    by_table_monthly: dict[str, list] = defaultdict(list)
    for r in monthly:
        by_table_monthly[r["table"]].append([r["month"], r["days"], r["rows"]])
    by_table_platform: dict[str, list] = defaultdict(list)
    for r in platform_monthly:
        by_table_platform[r["table"]].append(
            [r["kind"], r["key"], r["label"], r["month"], r["days"], r["rows_per_day"]]
        )
    by_table_stations: dict[str, list] = defaultdict(list)
    for r in stations_monthly:
        by_table_stations[r["table"]].append([r["id_column"], r["month"], r["stations"]])

    summaries: list[dict[str, Any]] = []
    search_index: dict[str, Any] = {"tables": {}, "aliases": {}}
    platforms: dict[tuple[str, str], dict[str, Any]] = {}
    known_issues: list[dict[str, Any]] = []
    catalog_dates: list[str] = []

    wanted = set(tables) if tables else None
    for t in sorted(inv_tables["tables"], key=lambda x: x["data_path"]):
        dp = t["data_path"]
        if wanted is not None and dp not in wanted:
            continue
        s = slug(dp)
        cat = _read(build / "catalog" / f"{s}.json")
        info, page = cat["info"], cat["page"]
        hourly = _is_hourly(t["group"], t["tank"])
        columns = [_column_record(c) for c in cat["columns"]]
        leaf_count = sum(1 for c in columns if not c["type"].startswith("struct"))
        if info.get("catalog_updated"):
            catalog_dates.append(info["catalog_updated"])
        summary = {
            "table": dp,
            "iceberg_name": t["table"],
            "slug": s,
            "group": t["group"],
            "tank": t["tank"],
            "msg_type": t["msg_type"],
            "title": info.get("short_title") or info.get("description") or dp,
            "description": info.get("description") or "",
            "rows": t["rows"],
            "files": t["files"],
            "bytes": t["bytes"],
            "first_date": t["first_date"],
            "last_date": t["last_date"],
            "days": t["days"],
            "n_epochs": len(cat["epochs"]),
            "hourly": hourly,
            "hyperspectral": t["group"] in HYPERSPECTRAL_GROUPS,
            "n_columns": len(columns),
            "n_leaf_columns": leaf_count,
            "has_warning": bool(page.get("warning")),
        }
        summaries.append(summary)
        detail = {
            **summary,
            "path_template": f"{dp}/OBS_DATE={{date}}/{_file_glob(dp, t['tank'], t['msg_type'], hourly)}",
            "decoder_versions": info.get("decoder_versions", []),
            "catalog_updated": info.get("catalog_updated"),
            "epochs": cat["epochs"],
            "decisions": [_public_decision(d) for d in info.get("decisions", [])],
            "columns": columns,
            "warning": page.get("warning"),
            "note": page.get("note"),
            "monthly": by_table_monthly.get(dp, []),
            "platforms_monthly": by_table_platform.get(dp, []),
            "stations_monthly": by_table_stations.get(dp, []),
        }
        _write(out / "tables" / f"{s}.json", detail)

        daily = _read(build / "inventory" / "daily" / f"{s}.json")
        _write(out / "daily" / f"{s}.json", {"d": [r["d"] for r in daily], "n": [r["n"] for r in daily]})

        aliases = sorted({w for pat, words in ALIASES if re.search(pat, dp) for w in words})
        search_index["tables"][dp] = {
            "columns": [[c["path"], c["description"], c["units"]] for c in columns],
            "platforms": sorted({(r[0], r[1], r[2] or "") for r in by_table_platform.get(dp, [])}),
            "aliases": aliases,
            "primary_for": sorted({w for pat, words in PRIMARY if re.search(pat, dp) for w in words}),
        }
        for kind, key, label, month, _days, _rpd in by_table_platform.get(dp, []):
            p = platforms.setdefault((kind, key), {"kind": kind, "key": key, "label": label, "tables": {}})
            span = p["tables"].setdefault(dp, [month, month])
            span[0], span[1] = min(span[0], month), max(span[1], month)

        for field, severity in (("warning", "warning"), ("note", "info")):
            if page.get(field):
                known_issues.append(
                    {
                        "id": f"{s}-{field}",
                        "tables": [dp],
                        "start": t["first_date"],
                        "end": t["last_date"],
                        "severity": severity,
                        "summary": page[field].split(". ")[0].rstrip(".") + ".",
                        "detail": page[field],
                        "source": "catalog page",
                    }
                )

    _write(out / "tables.json", {"groups": groups, "tables": summaries})
    _write(out / "search_index.json", search_index)
    _write(
        out / "platforms.json",
        [
            {
                **p,
                "tables": [
                    {"table": k, "first_month": v[0], "last_month": v[1]} for k, v in sorted(p["tables"].items())
                ],
            }
            for p in sorted(platforms.values(), key=lambda p: (p["kind"], p["key"] or ""))
        ],
    )
    _write(out / "known_issues.json", known_issues)

    # Update log. The docs-demo rows are illustrative; at launch this comes from inventory/updates.json.
    _write(
        out / "updates.json",
        {
            "illustrative": True,
            "entries": [
                {
                    "published": "2026-10-23",
                    "tables": ["*"],
                    "start": "2026-06-02",
                    "end": "2026-10-01",
                    "kind": "append",
                    "summary": "Forward fill to 2026-10-01",
                },
                {
                    "published": "2026-10-02",
                    "tables": ["iasi/mtiasi/NC021241"],
                    "start": "2008-01-01",
                    "end": "2026-06-01",
                    "kind": "fix",
                    "summary": "IASICHN.SCRA dropped; exactly rebuildable from SRAD",
                },
            ],
        },
    )

    docs_index = []
    for section in DOC_SECTIONS:
        for mdx in sorted((docs_demo / "src" / "content" / "docs" / section).glob("*.mdx")):
            title, md = _mdx_to_markdown(mdx.read_text())
            page_id = f"{section}/{mdx.stem}"
            (out / "docs" / section).mkdir(parents=True, exist_ok=True)
            (out / "docs" / section / f"{mdx.stem}.md").write_text(md)
            docs_index.append({"page": page_id, "title": title, "uri": f"nnja://docs/{page_id}"})
    default_loc = LOCATIONS[DEFAULT_LOCATION]
    if (al := default_loc.get("arraylake")) and al.get("available"):
        title, md = arraylake_doc.render(al, default_loc["parquet_root"])
        section, stem = arraylake_doc.PAGE_ID.split("/")
        (out / "docs" / section).mkdir(parents=True, exist_ok=True)
        (out / "docs" / section / f"{stem}.md").write_text(md)
        docs_index.append(
            {"page": arraylake_doc.PAGE_ID, "title": title, "uri": f"nnja://docs/{arraylake_doc.PAGE_ID}"}
        )
    _write(out / "docs" / "index.json", docs_index)

    catalog_as_of = inv_tables.get("updated_at", "")[:10] or max(catalog_dates, default="")
    manifest = {
        "bundle_version": BUNDLE_VERSION,
        "catalog_as_of": catalog_as_of,
        "built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "source": "nnja-docs-demo build (brightband-core experimental/daniel/nnja-docs-demo)",
        "contract_version": 0,
        "n_tables": len(summaries),
        "locations": LOCATIONS,
        "default_location": DEFAULT_LOCATION,
        "gaps": [
            "Per-column compressed sizes are not in the bundle yet; byte estimates scale by column count.",
            "Day completeness (missing cycles) needs the partition_stats rollup; not in the bundle yet.",
            "The update log holds illustrative entries until inventory/updates.json is published.",
            "Read recipes (D1) have not been re-measured on the public bucket.",
        ],
    }
    _write(out / "manifest.json", manifest)
    return manifest
