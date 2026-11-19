import pytest

from nnja_ai_mcp.core import CatalogError
from nnja_ai_mcp.core import discover as D

pytestmark = pytest.mark.anyio


async def test_every_response_carries_catalog_date(cat):
    r = await D.describe_table(cat, "ADPUPA")
    assert r["catalog_as_of"] == "2026-10-23"


async def test_search_alias_and_platform(cat):
    r = await D.search(cat, "radiosonde")
    assert r["tables"][0]["table"] == "conv/prepbufr/ADPUPA"
    r = await D.search(cat, "NOAA 20 microwave")
    assert r["tables"][0]["table"] == "atms/atms/NC021203"
    assert any(p["label"] == "NOAA 20" for p in r["platforms"])


async def test_search_prefers_primary_table(cat):
    # ADPUPA and the native rawinsonde tank share the alias; the PREPBUFR subset is the primary table.
    for q in ("radiosonde", "radiosonde temperature"):
        r = await D.search(cat, q)
        top, second = r["tables"][0], r["tables"][1]
        assert top["table"] == "conv/prepbufr/ADPUPA", q
        assert any("primary table" in w for w in top["why"])
        assert second["table"] == "conv/convbufr/adpupa/NC002001"


async def test_search_alternate_platform_name(cat):
    r = await D.search(cat, "Metop-B")
    assert any(p["key"] == "3" for p in r["platforms"])
    assert all(p["key"] != "4" for p in r["platforms"])  # "Metop-A" must not match via the stopword "a"


async def test_search_plural_folding(cat):
    r = await D.search(cat, "GOES-16 winds")
    assert r["tables"][0]["table"] == "amv/satwnd/NC005030"


async def test_describe_table_hourly_and_caveats(cat):
    r = await D.describe_table(cat, "mtiasi")
    assert r["layout"]["files"] == "one per hour (hHH)"
    assert "h*.parquet" in r["layout"]["path_template"]
    assert r["caveats"] and "SCRA" in r["caveats"][0]["detail"]
    assert "read_advice" in r


async def test_describe_columns_codes_and_not_found(cat):
    r = await D.describe_columns(cat, "NC021203", columns=["SAID", "bogus"], codes=True)
    said = r["columns"][0]
    assert said["path"] == "SAID" and said["table_kind"] == "code" and said["codes"]
    assert r["not_found"][0]["name"] == "bogus"


async def test_describe_columns_struct_expands_children(cat):
    r = await D.describe_columns(cat, "NC021203", columns=["LTLONH"])
    assert [c["path"] for c in r["columns"]] == ["LTLONH", "LTLONH.CLATH", "LTLONH.CLONH"]


async def test_coverage_gaps_for_sparse_table(cat):
    r = await D.coverage(cat, "amv/satwnd/NC005022")
    assert r["totals"]["days_with_files"] == 16
    assert r["gaps"]["count"] > 0
    assert r["gaps"]["longest"][0]["days"] == 51


async def test_coverage_by_platform(cat):
    r = await D.coverage(cat, "NC021203", platform="NOAA 20", start="2024", end="2024")
    assert len(r["series"]) == 12 and r["platform"]["key"] == "225"


async def test_coverage_unknown_platform(cat):
    with pytest.raises(CatalogError):
        await D.coverage(cat, platform="Sputnik 1")


async def test_schema_history_column(cat):
    r = await D.schema_history(cat, "NC005030", column="GNAPS")
    assert len(r["epochs"]) == 2
    assert r["column"]["epochs_mentioning"] == [2]
    assert "reading_advice" in r
    assert all("ref" not in d for d in r["decode_decisions"])  # internal tracker refs stripped


async def test_known_issues_window(cat):
    assert (await D.known_issues(cat, "NC005022", "2009", "2009"))["issues"]
    assert not (await D.known_issues(cat, "NC005022", "2015", "2016"))["issues"]


async def test_update_log_marks_illustrative(cat):
    r = await D.update_log(cat, "2026-10-01", ["mtiasi"])
    assert len(r["entries"]) == 2 and "warning" in r


async def test_describe_table_access_paths(cat):
    r = await D.describe_table(cat, "conv/convbufr/adpupa/NC002001")
    al = r["access"]["arraylake"]
    assert al["identifier"] == "nnja-ai-v2.conv.convbufr.adpupa.nc002001"
    assert al["duckdb"].startswith('al."nnja-ai-v2.conv.convbufr.adpupa".nc002001')
    assert al["spark"] == "al.`nnja-ai-v2`.conv.convbufr.adpupa.nc002001"
    assert al["web_app_path"] == "conv/convbufr/adpupa/nc002001"
    assert r["access"]["iceberg_static"]["name"] == "nnja_v2.conv_convbufr_adpupa_nc002001"
