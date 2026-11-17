import pytest

from nnja_ai_mcp.core import CatalogError, LocalFetcher
from nnja_ai_mcp.core.catalog import find_column

BUNDLE = __import__("pathlib").Path(__file__).parent / "fixtures" / "bundle"

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    "name",
    [
        "atms/atms/NC021203",
        "nnja_v2.atms_atms_nc021203",
        "atms-atms-nc021203",
        "NC021203",
        "nc021203",
        "/atms/atms/NC021203/",
    ],
)
async def test_resolve_accepts_every_name_form(cat, name):
    assert (await cat.resolve(name))["table"] == "atms/atms/NC021203"


async def test_resolve_tank_name_when_unique(cat):
    assert (await cat.resolve("mtiasi"))["table"] == "iasi/mtiasi/NC021241"


async def test_unknown_table_suggests_close_matches(cat):
    with pytest.raises(CatalogError) as e:
        await cat.resolve("atms/atms/NC021204")
    assert "atms/atms/NC021203" in e.value.suggestions


async def test_find_column_by_path_and_leaf(cat):
    d = await cat.table("NC021203")
    assert find_column(d, "LTLONH.CLATH")["path"] == "LTLONH.CLATH"
    assert find_column(d, "clath")["path"] == "LTLONH.CLATH"
    assert find_column(d, "TMBR")["path"] == "ATMSCH.TMBR"
    assert find_column(d, "NOPE") is None


async def test_unpublished_location_is_refused(cat):
    with pytest.raises(CatalogError, match="not available yet"):
        await cat.location("nodd")


async def test_fetcher_refuses_paths_outside_bundle(cat):
    with pytest.raises(FileNotFoundError):
        await LocalFetcher(BUNDLE)("../../conftest.py")


async def test_docs_pages(cat):
    pages = [p["page"] for p in await cat.docs_index()]
    assert "get-started/choose-a-route" in pages
    text = await cat.doc("get-started/choose-a-route")
    assert text.startswith("# Choose a route")
    assert "import " not in text.split("\n")[2]  # MDX imports stripped
