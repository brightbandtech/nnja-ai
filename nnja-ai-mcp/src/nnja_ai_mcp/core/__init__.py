"""The server's core: catalog, discovery tools, planner, renderer and linter.

Plain async Python with no MCP imports, so the same code runs over stdio, hosted HTTP, or Pyodide.
"""

from nnja_ai_mcp.core.catalog import Catalog, CatalogError
from nnja_ai_mcp.core.fetch import Fetcher, LocalFetcher

__all__ = ["Catalog", "CatalogError", "Fetcher", "LocalFetcher"]
