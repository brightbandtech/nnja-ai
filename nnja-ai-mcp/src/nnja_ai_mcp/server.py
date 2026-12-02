"""The MCP layer: registers the core tools, resources and prompts on an ``MCPServer``.

Everything substantive lives in ``nnja_ai_mcp.core``; this module only declares the MCP surface.
"""

from __future__ import annotations

import functools
from collections.abc import Awaitable, Callable
from typing import Annotated, Any, Literal

from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from nnja_ai_mcp import __version__
from nnja_ai_mcp.core import Catalog, CatalogError, discover, lint, plan

INSTRUCTIONS = """\
NNJA-AI v2 is an AI-ready archive of NOAA/NASA observations (satellite radiances, winds, radiosondes,
aircraft, surface reports, GNSS-RO) as Parquet, one table per NCEP message type, partitioned by
OBS_DATE. This server answers from the published catalog and returns read plans and runnable code.
It never reads or returns the data itself.

How to use it:
1. `search` before guessing table or column names. Names are NCEP mnemonics (ADPUPA, NC021203, TMBR).
2. `describe_table` / `describe_columns` to confirm the columns, units and code tables you need.
3. `coverage`, `schema_history` and `known_issues` before a long or multi-year read.
4. `plan_read` before writing read code. It picks the route (Iceberg or plain Parquet) and engine,
   estimates the size, and returns a self-contained script.
   Iceberg tables are also served by Arraylake (Earthmover's Iceberg REST catalog), named
   <namespace>.<data path, lowercase, dot-separated>; `describe_table` gives each table's name.
   Use `catalog="arraylake"` when the user works in Arraylake, or wants to reach tables by name from
   PyIceberg (Earthmover's recommended client), DuckDB or Spark (see nnja://docs/access/arraylake).
5. `review_snippet` on any code you write or edit, before running it.
Always read with a time window and an explicit column list. Every answer carries `catalog_as_of`:
record the date you read the data, because fixes overwrite data in place (`update_log` lists them).
"""

RO = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False)

TableArg = Annotated[
    str,
    Field(
        description="Table: data path (atms/atms/NC021203), Iceberg name, Arraylake identifier "
        "(nnja-ai-v2.atms.atms.nc021203), or unique message type (ADPUPA)."
    ),
]
DateArg = Annotated[str | None, Field(description="YYYY, YYYY-MM or YYYY-MM-DD.")]


def _friendly(fn: Callable[..., Awaitable[dict[str, Any]]]) -> Callable[..., Awaitable[dict[str, Any]]]:
    """Report bad names and arguments as tool errors the agent can act on (with close matches)."""

    @functools.wraps(fn)
    async def wrapper(*args: Any, **kwargs: Any) -> dict[str, Any]:
        try:
            return await fn(*args, **kwargs)
        except (CatalogError, ValueError) as e:
            raise ToolError(str(e)) from e

    return wrapper


def build_server(cat: Catalog) -> MCPServer:
    """Create the MCP server over a catalog.

    Args:
        cat: Catalog to answer from.

    Returns:
        A configured ``MCPServer``.
    """
    mcp = MCPServer(
        name="nnja-ai",
        title="NNJA-AI v2 observations",
        instructions=INSTRUCTIONS,
        version=__version__,
        website_url="https://github.com/brightbandtech/nnja-ai",
    )

    @mcp.tool(annotations=RO)
    @_friendly
    async def search(
        query: Annotated[
            str, Field(description="Free text: sensor, platform, report type or variable, e.g. 'GOES-16 winds'.")
        ],
        limit: Annotated[int, Field(ge=1, le=30)] = 10,
    ) -> dict[str, Any]:
        """Find tables, columns and platforms (satellites, report types) matching a query, each with why it matched."""
        return await discover.search(cat, query, limit)

    @mcp.tool(annotations=RO)
    @_friendly
    async def describe_table(table: TableArg) -> dict[str, Any]:
        """Describe a table: title, span, size, file layout, schema epochs, key columns, satellites and caveats."""
        return await discover.describe_table(cat, table)

    @mcp.tool(annotations=RO)
    @_friendly
    async def describe_columns(
        table: TableArg,
        columns: Annotated[
            list[str] | None, Field(description="Column paths or mnemonics (LTLONH.CLATH or CLATH).")
        ] = None,
        pattern: Annotated[
            str | None, Field(description="Glob over column paths or descriptions, e.g. 'ATMSCH.*' or '*TEMPERATURE*'.")
        ] = None,
        on_date: Annotated[str | None, Field(description="Only columns present on this date (YYYY-MM-DD).")] = None,
        codes: Annotated[bool, Field(description="Include code / flag table entries.")] = False,
        limit: Annotated[int, Field(ge=1, le=200)] = 50,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """Column types, units, descriptions, presence dates and code tables, by name or by pattern."""
        return await discover.describe_columns(cat, table, columns, pattern, on_date, codes, limit, offset)

    @mcp.tool(annotations=RO)
    @_friendly
    async def coverage(
        table: Annotated[str | None, Field(description="Table name. Optional when platform is given.")] = None,
        platform: Annotated[
            str | None, Field(description="Satellite or report type: SAID/TYP code or label ('NOAA 20').")
        ] = None,
        start: DateArg = None,
        end: DateArg = None,
        by: Literal["year", "month", "day"] = "month",
        limit: Annotated[int, Field(ge=1, le=400)] = 120,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """What exists when: rows by period, missing and empty days, and a per-satellite / report-type split."""
        return await discover.coverage(cat, table, platform, start, end, by, limit, offset)

    @mcp.tool(annotations=RO)
    @_friendly
    async def schema_history(
        table: TableArg,
        column: Annotated[str | None, Field(description="Optional column to trace.")] = None,
    ) -> dict[str, Any]:
        """Content schema epochs (columns added, removed, retyped) and decode decisions, with read advice."""
        return await discover.schema_history(cat, table, column)

    @mcp.tool(annotations=RO)
    @_friendly
    async def known_issues(
        table: Annotated[str | None, Field(description="Table name (default: all).")] = None,
        start: DateArg = None,
        end: DateArg = None,
    ) -> dict[str, Any]:
        """Documented caveats for a table and date span (suspect data, dropped fields, partial coverage)."""
        return await discover.known_issues(cat, table, start, end)

    @mcp.tool(annotations=RO)
    @_friendly
    async def update_log(
        since: Annotated[str, Field(description="Your access date (YYYY-MM-DD).")],
        tables: Annotated[list[str] | None, Field(description="Tables to check (default: all).")] = None,
    ) -> dict[str, Any]:
        """Appends and fixes published after a date, to check whether earlier results are affected."""
        return await discover.update_log(cat, since, tables)

    @mcp.tool(annotations=RO)
    @_friendly
    async def plan_read(
        tables: Annotated[list[str], Field(min_length=1, max_length=10, description="Tables to read.")],
        start: Annotated[str, Field(description="Window start: YYYY-MM-DD or YYYY-MM-DDTHH:MM (UTC).")],
        end: Annotated[str, Field(description="Window end. A date includes its whole day; a datetime is exclusive.")],
        columns: Annotated[
            list[str] | None,
            Field(description="Columns (paths or mnemonics), plus 'cycle' (derived). Default: time, location, id."),
        ] = None,
        bbox: Annotated[
            list[float] | None, Field(min_length=4, max_length=4, description="[west, south, east, north] in degrees.")
        ] = None,
        platforms: Annotated[
            list[str] | None, Field(description="Satellites or report types to keep (codes or labels).")
        ] = None,
        route: Literal["auto", "parquet", "iceberg"] = "auto",
        engine: Annotated[
            Literal["duckdb", "polars", "pyarrow", "pyiceberg"] | None,
            Field(description="Default duckdb. Parquet: duckdb, polars, pyarrow. Iceberg: duckdb, pyiceberg."),
        ] = None,
        output: Literal["dataframe", "arrow", "parquet"] = "dataframe",
        catalog: Annotated[
            Literal["static", "arraylake"] | None,
            Field(
                description="Iceberg catalog. static: the tables.json index (Google credentials only). "
                "arraylake: Earthmover's Iceberg REST catalog, tables by name (needs an Arraylake token). "
                "Default: the location's default. arraylake with route auto picks Iceberg."
            ),
        ] = None,
    ) -> dict[str, Any]:
        """Plan a read (route, partitions, columns, filters, size, warnings) and return a runnable PEP 723 script."""
        return await plan.plan_read(
            cat, tables, start, end, columns, bbox, platforms, route, engine, output, catalog=catalog
        )

    @mcp.tool(annotations=RO)
    @_friendly
    async def review_snippet(
        code: Annotated[str, Field(max_length=100_000, description="Python or SQL that reads NNJA-AI.")],
        language: Literal["auto", "python", "sql"] = "auto",
    ) -> dict[str, Any]:
        """Lint read code for NNJA-AI pitfalls (no time window, SELECT *, unknown names). Never runs it."""
        return await lint.review_snippet(cat, code, language)

    @mcp.resource("nnja://docs", mime_type="application/json", description="Index of the docs pages.")
    async def docs_index() -> str:
        import json

        return json.dumps(await cat.docs_index())

    @mcp.resource("nnja://docs/{section}/{page}", mime_type="text/markdown", description="A docs page as Markdown.")
    async def docs_page(section: str, page: str) -> str:
        return await cat.doc(f"{section}/{page}")

    @mcp.resource(
        "nnja://table/{slug}",
        mime_type="application/json",
        description="Full catalog record for one table (slug form: atms-atms-nc021203).",
    )
    async def table_record(slug: str) -> str:
        import json

        d = await cat.table(slug)
        return json.dumps({k: v for k, v in d.items() if k not in ("platforms_monthly", "stations_monthly")})

    @mcp.prompt(title="Explore a type")
    def explore_a_type(topic: str) -> str:
        """Find and understand the table(s) for an observation type."""
        return (
            f"Find the NNJA-AI v2 table(s) for: {topic}. Use search, then describe_table on the best match. "
            "Summarize what it holds, its span and size, key columns with units, schema changes, and caveats. "
            "Finish with a plan_read for one representative day."
        )

    @mcp.prompt(title="Availability audit")
    def availability_audit(table: str, start: str, end: str) -> str:
        """Audit what exists for a table and window, by platform, with gaps."""
        return (
            f"Audit availability of {table} from {start} to {end}. Use coverage (by month, then by day where "
            "there are gaps), the per-platform breakdown, and known_issues. Report gaps, empty days and "
            "platform changes as a table."
        )

    @mcp.prompt(title="Validate against BUFR")
    def validate_against_bufr(table: str, date: str) -> str:
        """Trace rows back to the source BUFR file, message and subset."""
        return (
            f"For {table} on {date}, explain how to trace a row to its BUFR message: the provenance columns "
            "(SRC_FILENAME, MSG_IDX, SUBSET_IDX), the cycle from SRC_FILENAME, and the code tables of the "
            "columns involved (describe_columns with codes=true). Produce a plan_read that selects them."
        )

    @mcp.prompt(title="Training cross-section")
    def training_cross_section(tables: str, start: str, end: str, columns: str) -> str:
        """Plan a reproducible multi-type training extract."""
        return (
            f"Plan a reproducible training extract of {tables} from {start} to {end} with columns {columns}. "
            "Check schema_history and known_issues for each table, then plan_read with output='parquet'. "
            "State the access date to record and how to check update_log later."
        )

    return mcp
