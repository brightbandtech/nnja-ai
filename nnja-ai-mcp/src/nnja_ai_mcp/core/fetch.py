"""Fetchers: how the catalog reads bundle files.

The core never opens files or sockets itself. It is handed an async fetcher, so the same code runs
over a local directory (stdio, tests), an HTTP origin (hosted), or Pyodide's ``fetch``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol


class Fetcher(Protocol):
    """Read one bundle file by its relative path."""

    async def __call__(self, path: str) -> bytes:
        """Return the file's bytes.

        Args:
            path: Path relative to the bundle root, e.g. ``tables/atms-atms-nc021203.json``.

        Raises:
            FileNotFoundError: If the file does not exist.
        """
        ...


class LocalFetcher:
    """Read bundle files from a local directory."""

    def __init__(self, root: Path | str) -> None:
        """Create a fetcher rooted at a bundle directory.

        Args:
            root: Bundle directory (contains ``manifest.json``).

        Raises:
            FileNotFoundError: If ``root/manifest.json`` does not exist.
        """
        self.root = Path(root).expanduser().resolve()
        if not (self.root / "manifest.json").is_file():
            raise FileNotFoundError(f"no catalog bundle at {self.root} (manifest.json missing)")

    async def __call__(self, path: str) -> bytes:
        """Read one file under the root, refusing paths that escape it."""
        target = (self.root / path).resolve()
        if self.root not in target.parents:
            raise FileNotFoundError(path)
        return target.read_bytes()
