"""The catalog: lazy, cached access to the bundle, plus name resolution.

Nothing here reads the data bucket. Everything comes from the catalog bundle (see
``nnja_ai_mcp.bundle``), loaded file by file on first use and kept in memory.
"""

from __future__ import annotations

import difflib
import json
from typing import Any

from nnja_ai_mcp.core.fetch import Fetcher


class CatalogError(LookupError):
    """A name that isn't in the catalog. Carries close matches so the agent can retry."""

    def __init__(self, message: str, suggestions: list[str] | None = None) -> None:
        """Create the error.

        Args:
            message: What was not found.
            suggestions: Close matches from the catalog, best first.
        """
        self.suggestions = suggestions or []
        if self.suggestions:
            message = f"{message} Did you mean: {', '.join(self.suggestions)}?"
        super().__init__(message)


class Catalog:
    """Read-only view of one catalog bundle."""

    def __init__(self, fetch: Fetcher) -> None:
        """Create a catalog over a bundle.

        Args:
            fetch: Async fetcher for bundle files.
        """
        self._fetch = fetch
        self._cache: dict[str, Any] = {}

    async def _json(self, path: str) -> Any:
        if path not in self._cache:
            self._cache[path] = json.loads(await self._fetch(path))
        return self._cache[path]

    async def manifest(self) -> dict[str, Any]:
        """Return the bundle manifest."""
        return await self._json("manifest.json")

    async def catalog_as_of(self) -> str:
        """Return the date the catalog describes (ISO date)."""
        return (await self.manifest())["catalog_as_of"]

    async def summaries(self) -> list[dict[str, Any]]:
        """Return one summary per table."""
        return (await self._json("tables.json"))["tables"]

    async def groups(self) -> dict[str, dict[str, str]]:
        """Return group labels and blurbs keyed by group id."""
        return (await self._json("tables.json"))["groups"]

    async def search_index(self) -> dict[str, Any]:
        """Return the search index (columns, platforms and aliases per table)."""
        return await self._json("search_index.json")

    async def platforms(self) -> list[dict[str, Any]]:
        """Return every satellite / report-type key with the tables it appears in."""
        return await self._json("platforms.json")

    async def known_issues(self) -> list[dict[str, Any]]:
        """Return the documented caveats."""
        return await self._json("known_issues.json")

    async def updates(self) -> dict[str, Any]:
        """Return the update log."""
        return await self._json("updates.json")

    async def docs_index(self) -> list[dict[str, str]]:
        """Return the docs pages (page id, title, resource URI)."""
        return await self._json("docs/index.json")

    async def doc(self, page: str) -> str:
        """Return one docs page as Markdown.

        Args:
            page: Page id, e.g. ``get-started/choose-a-route``.

        Raises:
            CatalogError: If the page does not exist.
        """
        pages = [p["page"] for p in await self.docs_index()]
        if page not in pages:
            raise CatalogError(f"No docs page '{page}'.", difflib.get_close_matches(page, pages, n=3, cutoff=0.3))
        return (await self._fetch(f"docs/{page}.md")).decode()

    async def location(self, name: str | None = None) -> tuple[str, dict[str, Any]]:
        """Return a data location by name (default: the manifest's default).

        Args:
            name: Location name such as ``dev`` or ``nodd``.

        Raises:
            CatalogError: If the location is unknown or not published yet.
        """
        m = await self.manifest()
        name = name or m["default_location"]
        loc = m["locations"].get(name)
        if loc is None:
            raise CatalogError(f"Unknown location '{name}'.", list(m["locations"]))
        if not loc.get("available"):
            avail = [k for k, v in m["locations"].items() if v.get("available")]
            raise CatalogError(f"Location '{name}' is not available yet: {loc['description']}", avail)
        return name, loc

    async def arraylake_namespaces(self) -> list[str]:
        """Return the Arraylake top-level namespaces of every location that has one."""
        locs = (await self.manifest())["locations"].values()
        return [al["namespace"] for loc in locs if (al := loc.get("arraylake"))]

    async def iceberg_catalog(self, loc: dict[str, Any], name: str | None) -> str:
        """Choose the Iceberg catalog for a read: ``static`` (the tables.json index) or ``arraylake``.

        Args:
            loc: A location record from the manifest.
            name: The requested catalog, or None for the location's default.

        Raises:
            CatalogError: If the requested catalog isn't offered at this location.
        """
        offered = [c for c, ok in iceberg_catalogs(loc).items() if ok]
        name = name or loc.get("default_iceberg_catalog", "static")
        if name in offered:
            return name
        if not offered:
            raise CatalogError("This location has no Iceberg catalog yet; use route='parquet'.")
        raise CatalogError(f"This location has no '{name}' Iceberg catalog.", offered)

    async def resolve(self, name: str) -> dict[str, Any]:
        """Resolve a table name to its summary.

        Accepts a data path (``atms/atms/NC021203``), an Iceberg name (``nnja_v2.atms_atms_nc021203``),
        an Arraylake identifier (``nnja-ai-v2.atms.atms.nc021203``), a slug (``atms-atms-nc021203``) or a
        message type when it is unique (``NC021203``, ``ADPUPA``). Matching ignores case.

        Args:
            name: Table name in any accepted form.

        Returns:
            The table summary.

        Raises:
            CatalogError: With close matches if nothing (or more than one table) matches.
        """
        key = name.strip().strip("/").lower()
        tables = await self.summaries()
        for ns in await self.arraylake_namespaces():  # an Arraylake identifier: <namespace>.<path levels>.<type>
            if key.startswith(ns.lower() + "."):
                key = key[len(ns) + 1 :].replace(".", "/")
        for t in tables:
            if key in (t["table"].lower(), t["iceberg_name"].lower(), t["slug"], t["iceberg_name"].split(".")[-1]):
                return t
        by_type = [t for t in tables if t["msg_type"].lower() == key]
        if not by_type:  # a tank name such as mtiasi, when it holds one table
            by_type = [t for t in tables if t["tank"].split("/")[-1].lower() == key]
        if len(by_type) == 1:
            return by_type[0]
        if len(by_type) > 1:
            raise CatalogError(f"'{name}' matches more than one table.", [t["table"] for t in by_type])
        names = [t["table"] for t in tables]
        close = difflib.get_close_matches(name.strip("/"), names, n=5, cutoff=0.4)
        if not close:
            close = [n for n in names if key in n.lower()][:5]
        raise CatalogError(f"No table '{name}'. Use `search` to find tables.", close)

    async def table(self, name: str) -> dict[str, Any]:
        """Return the full per-table detail (columns, epochs, availability).

        Args:
            name: Table name in any form ``resolve`` accepts.
        """
        t = await self.resolve(name)
        return await self._json(f"tables/{t['slug']}.json")

    async def daily(self, name: str) -> dict[str, int]:
        """Return daily row counts for a table, keyed by ISO date.

        Args:
            name: Table name in any form ``resolve`` accepts.
        """
        t = await self.resolve(name)
        raw = await self._json(f"daily/{t['slug']}.json")
        return dict(zip(raw["d"], raw["n"], strict=True))


def find_column(detail: dict[str, Any], name: str) -> dict[str, Any] | None:
    """Find a column by full path, or by leaf mnemonic when the leaf is unique.

    Args:
        detail: Per-table detail.
        name: Column path (``LTLONH.CLATH``) or leaf mnemonic (``CLATH``). Case-insensitive.

    Returns:
        The column record, or None.
    """
    key = name.strip().upper()
    cols = detail["columns"]
    for c in cols:
        if c["path"].upper() == key:
            return c
    leaf = [c for c in cols if c["path"].upper().split(".")[-1].replace("[]", "") == key]
    if len(leaf) == 1:
        return leaf[0]
    # Prefer the shallowest when a leaf repeats (e.g. top-level SAID vs AMVIII.SAID).
    if leaf:
        return min(leaf, key=lambda c: c["path"].count("."))
    return None


def column_suggestions(detail: dict[str, Any], name: str, n: int = 5) -> list[str]:
    """Return close column paths for a name that wasn't found."""
    paths = [c["path"] for c in detail["columns"]]
    return difflib.get_close_matches(name.upper(), paths, n=n, cutoff=0.5) or difflib.get_close_matches(
        name.upper(), [p.split(".")[-1] for p in paths], n=n, cutoff=0.6
    )


def arraylake_identifier(namespace: str, data_path: str) -> list[str]:
    """Return a table's Arraylake identifier: the top-level namespace, then the data path, lowercased.

    ``conv/convbufr/adpupa/NC002001`` becomes ``[namespace, "conv", "convbufr", "adpupa", "nc002001"]``.
    Each path part is one nested namespace and the message type is the table. Nested names are
    case-sensitive in Arraylake and engines lowercase unquoted names, so every part is lowercase.

    Args:
        namespace: The Arraylake top-level namespace.
        data_path: The table's data path.
    """
    return [namespace, *data_path.strip("/").lower().split("/")]


def iceberg_catalogs(loc: dict[str, Any]) -> dict[str, bool]:
    """Which Iceberg catalogs a location offers: ``static`` (tables.json) and ``arraylake``."""
    return {
        "static": bool(loc.get("iceberg_catalog")),
        "arraylake": bool((loc.get("arraylake") or {}).get("available")),
    }
