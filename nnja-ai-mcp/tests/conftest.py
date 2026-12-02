"""Shared fixtures: a catalog over the six-table fixture bundle.

The fixture bundle is built from the docs-demo build with
``nnja-ai-mcp build-bundle --docs-demo <nnja-docs-demo> --out tests/fixtures/bundle --tables
atms/atms/NC021203 conv/prepbufr/ADPUPA conv/convbufr/adpupa/NC002001 iasi/mtiasi/NC021241
amv/satwnd/NC005030 amv/satwnd/NC005022``.
"""

from pathlib import Path

import pytest

from nnja_ai_mcp.core import Catalog, LocalFetcher

BUNDLE = Path(__file__).parent / "fixtures" / "bundle"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def cat() -> Catalog:
    return Catalog(LocalFetcher(BUNDLE))
