"""Command line: run the server, build a catalog bundle, or call a tool directly.

nnja-ai-mcp build-bundle --docs-demo <path>      # write the bundle (default ~/.cache/nnja-ai-mcp/bundle)
nnja-ai-mcp serve                                # MCP over stdio (what agents launch)
nnja-ai-mcp serve --http --port 8765             # stateless streamable HTTP at /mcp
nnja-ai-mcp call search '{"query": "radiosonde"}'  # one tool call, JSON out (no MCP)
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any

DEFAULT_BUNDLE = Path(os.environ.get("NNJA_MCP_BUNDLE", "~/.cache/nnja-ai-mcp/bundle")).expanduser()


def _catalog(bundle: Path):
    from nnja_ai_mcp.core import Catalog, LocalFetcher

    return Catalog(LocalFetcher(bundle))


def main(argv: list[str] | None = None) -> None:
    """Entry point for ``nnja-ai-mcp``."""
    ap = argparse.ArgumentParser(prog="nnja-ai-mcp", description="NNJA-AI v2 MCP server")
    sub = ap.add_subparsers(dest="cmd")

    s = sub.add_parser("serve", help="run the MCP server (default)")
    s.add_argument("--bundle", type=Path, default=DEFAULT_BUNDLE, help="catalog bundle directory")
    s.add_argument("--http", action="store_true", help="serve stateless streamable HTTP instead of stdio")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8765)

    b = sub.add_parser("build-bundle", help="build the catalog bundle from the docs-demo build")
    b.add_argument("--docs-demo", type=Path, required=True, help="root of the nnja-docs-demo project")
    b.add_argument("--out", type=Path, default=DEFAULT_BUNDLE)
    b.add_argument("--tables", nargs="*", help="only these data paths (for test fixtures)")

    c = sub.add_parser("call", help="call one tool directly and print its JSON result")
    c.add_argument("tool", help="tool name, e.g. search or plan_read")
    c.add_argument("args", nargs="?", default="{}", help="JSON object of arguments")
    c.add_argument("--bundle", type=Path, default=DEFAULT_BUNDLE)
    c.add_argument("--script-only", action="store_true", help="for plan_read: print only the script")

    a = ap.parse_args(argv)
    if a.cmd in (None, "serve"):
        bundle = getattr(a, "bundle", DEFAULT_BUNDLE)
        from nnja_ai_mcp.server import build_server

        server = build_server(_catalog(bundle))
        if getattr(a, "http", False):
            server.run("streamable-http", host=a.host, port=a.port, stateless_http=True, json_response=True)
        else:
            server.run("stdio")
    elif a.cmd == "build-bundle":
        from nnja_ai_mcp.bundle import build_bundle

        m = build_bundle(a.docs_demo, a.out, a.tables)
        print(f"wrote {a.out}: {m['n_tables']} tables, catalog as of {m['catalog_as_of']}", file=sys.stderr)
    elif a.cmd == "call":
        from nnja_ai_mcp.core import discover, lint, plan

        tools: dict[str, Callable[..., Coroutine[Any, Any, dict[str, Any]]]] = {
            "search": discover.search,
            "describe_table": discover.describe_table,
            "describe_columns": discover.describe_columns,
            "coverage": discover.coverage,
            "schema_history": discover.schema_history,
            "known_issues": discover.known_issues,
            "update_log": discover.update_log,
            "plan_read": plan.plan_read,
            "review_snippet": lint.review_snippet,
        }
        if a.tool not in tools:
            ap.error(f"unknown tool {a.tool}; one of {', '.join(tools)}")
        result: dict[str, Any] = asyncio.run(tools[a.tool](_catalog(a.bundle), **json.loads(a.args)))
        if a.script_only and "script" in result:
            print(result["script"])
        else:
            print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
