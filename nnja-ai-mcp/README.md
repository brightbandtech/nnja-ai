# nnja-ai-mcp (prototype)

An MCP server that helps AI agents find NNJA-AI v2 observations and write efficient reads. It answers
from a **catalog bundle** (small JSON files describing every table) and returns read plans and runnable
scripts. It never reads or returns the data itself.

Design: [NNJA-AI MCP Server — Design](https://claude.ai/artifact/CTtiScWpSZgnuD9etot5D9) (BB-680).

## Tools

| Tool | What it answers |
|---|---|
| `search(query)` | Which tables, columns and satellites / report types match, and why |
| `describe_table(table)` | Span, size, file layout, schema epochs, key columns, satellites, caveats |
| `describe_columns(table, columns \| pattern, on_date?, codes?)` | Types, units, presence dates, code / flag tables |
| `coverage(table?, platform?, start?, end?, by)` | Rows by year / month / day, missing and empty days, per-platform split |
| `schema_history(table, column?)` | Content schema epochs and decode decisions |
| `known_issues(table?, start?, end?)` | Documented caveats |
| `update_log(since, tables?)` | Appends and fixes after an access date |
| `plan_read(tables, start, end, columns?, bbox?, platforms?, route?, engine?, output?)` | A Plan plus a PEP 723 script (DuckDB, Polars, PyArrow or pyiceberg) |
| `review_snippet(code)` | Static lint of read code (never executed) |

There are also resources (`nnja://docs/{section}/{page}`, `nnja://table/{slug}`) and four prompts.

## Run it locally

```bash
cd nnja-ai-mcp
uv sync

# 1. Build the catalog bundle from the docs-demo build (brightband-core #1520).
#    `scripts/demo.sh pull` in the docs demo fetches its inputs.
uv run nnja-ai-mcp build-bundle \
    --docs-demo ~/workspace/brightband-core/experimental/daniel/nnja-docs-demo --out bundle

# 2. Call a tool directly (no MCP), e.g. to see a generated script.
uv run nnja-ai-mcp call --bundle bundle search '{"query": "GOES-16 winds"}'
uv run nnja-ai-mcp call --bundle bundle --script-only plan_read \
    '{"tables": ["ADPUPA"], "start": "2024-07-14", "end": "2024-07-14", "columns": ["OBS_TIME", "LAT", "LON", "SID", "TYP"]}'

# 3. Serve it.
uv run nnja-ai-mcp serve --bundle bundle                    # stdio
uv run nnja-ai-mcp serve --bundle bundle --http --port 8765  # stateless HTTP at http://127.0.0.1:8765/mcp
```

Add it to Claude Code (stdio):

```bash
claude mcp add nnja-ai -- uv run --directory "$PWD" nnja-ai-mcp serve --bundle "$PWD/bundle"
```

Generated scripts read the **dev bucket** (`gs://bb-nnja-ai-dev-v2`) with your Google
application-default credentials (`gcloud auth application-default login`). The public NODD location is
listed but unavailable until the archive is promoted (BB-598).

## Layout

```
src/nnja_ai_mcp/
  bundle.py         build the catalog bundle (standard library only)
  core/             no MCP imports; plain async Python over an injected fetcher
    catalog.py      lazy, cached bundle access and name resolution
    discover.py     search, describe_*, coverage, schema_history, known_issues, update_log
    plan.py         intent -> Plan (route, partitions, projection, filters, estimate, warnings)
    render.py       Plan -> PEP 723 script per engine
    lint.py         review_snippet rules (NNJA0xx / NNJA1xx)
  server.py         MCPServer wiring (official MCP Python SDK v2)
  cli.py            serve / build-bundle / call
tests/              core and in-process MCP tests over a five-table fixture bundle
```

## Prototype limits

- **Size estimates are rough.** They scale by the share of leaf columns selected; per-column compressed
  sizes aren't in the bundle yet.
- **Coverage gaps are days without a file.** Day completeness (missing cycles) needs the
  `partition_stats` rollup.
- **The update log is illustrative** until `inventory/updates.json` is published.
- **The Iceberg route** looks up each table's current metadata file in `iceberg/v2/tables.json` at run
  time.
- **`LON` is assumed to be in [-180, 180]** for bounding boxes.

Tests: `uv run pytest`.
