import ast

import pytest

from nnja_ai_mcp.core import CatalogError
from nnja_ai_mcp.core import lint as L
from nnja_ai_mcp.core import plan as P

pytestmark = pytest.mark.anyio


async def _plan(cat, **kw):
    r = await P.plan_read(cat, **kw)
    ast.parse(r["script"])  # always valid Python
    return r


async def test_short_window_uses_parquet(cat):
    r = await _plan(cat, tables=["NC021203"], start="2024-07-14", end="2024-07-14", columns=["OBS_TIME", "LAT"])
    p = r["plan"]
    assert p["route"] == "parquet" and p["engine"] == "duckdb"
    rd = p["reads"][0]
    assert rd["partitions"] == ["gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203/OBS_DATE=2024-07-14/*.parquet"]
    assert rd["estimate"]["rows"] == 6_220_800  # docs quickstart count for this day
    assert '"OBS_TIME_EPOCH"' not in r["script"]  # whole days: the partition is the filter


async def test_long_or_multi_epoch_window_uses_iceberg(cat):
    r = await _plan(cat, tables=["ADPUPA"], start="2010", end="2012", columns=["OBS_TIME", "TYP"])
    assert r["plan"]["route"] == "iceberg"
    assert "iceberg_scan('{metadata}')" in r["script"]
    assert "partitions" not in r["plan"]["reads"][0]
    assert "TIMESTAMPTZ '2010-01-01T00:00:00+00:00'" in r["script"]  # UTC, not local time
    r = await _plan(cat, tables=["NC005030"], start="2019-12-01", end="2019-12-10", columns=["SAID"])
    assert r["plan"]["route"] == "iceberg" and "2 schema epochs" in r["plan"]["route_reason"]


async def test_partial_day_window_filters_epoch_seconds(cat):
    r = await _plan(cat, tables=["NC021203"], start="2024-07-14T06:00", end="2024-07-14T12:00", columns=["LAT"])
    rd = r["plan"]["reads"][0]
    assert rd["window"]["partial_days"] and rd["end_epoch"] - rd["start_epoch"] == 6 * 3600
    assert '"OBS_TIME_EPOCH" >= 1720936800' in r["script"]
    assert rd["estimate"]["rows"] == 6_220_800 // 4


async def test_nested_columns_platforms_bbox_and_cycle(cat):
    r = await _plan(
        cat,
        tables=["NC021203"],
        start="2024-07-14",
        end="2024-07-14",
        columns=["CLATH", "ATMSCH.TMBR", "cycle"],
        platforms=["NOAA 20"],
        bbox=[170, -10, -170, 10],
    )
    s = r["script"]
    assert '"LTLONH"."CLATH" AS "LTLONH.CLATH"' in s
    assert '"SAID" IN (225)' in s
    assert '("LON" >= 170 OR "LON" <= -170)' in s  # antimeridian
    assert "regexp_extract" in s


async def test_list_of_struct_column_selects_parent(cat):
    r = await _plan(cat, tables=["NC005030"], start="2024-07-14", end="2024-07-14", columns=["GNAPS"])
    rd = r["plan"]["reads"][0]
    assert rd["columns"] == ["AMVQIC"]
    assert any("list of structs" in w for w in rd["warnings"])


async def test_unknown_column_and_scra(cat):
    with pytest.raises(CatalogError) as e:
        await P.plan_read(cat, ["mtiasi"], "2024-07-14", "2024-07-14", columns=["IASICHN.SCRA"])
    assert "SRAD" in str(e.value)


async def test_window_outside_table_span(cat):
    with pytest.raises(ValueError, match="no data in the window"):
        await P.plan_read(cat, ["NC021203"], "2009-01-01", "2009-01-02")


async def test_hyperspectral_warns_to_stream(cat):
    r = await _plan(cat, tables=["mtiasi"], start="2024-07-14", end="2024-07-14", columns=["IASICHN.SRAD"])
    assert any("output='parquet'" in w for w in r["plan"]["warnings"])


@pytest.mark.parametrize(
    ("engine", "route", "output"),
    [
        ("duckdb", "parquet", "dataframe"),
        ("duckdb", "parquet", "parquet"),
        ("duckdb", "iceberg", "arrow"),
        ("polars", "parquet", "dataframe"),
        ("polars", "parquet", "parquet"),
        ("pyarrow", "parquet", "arrow"),
        ("pyarrow", "parquet", "parquet"),
        ("pyiceberg", "iceberg", "dataframe"),
        ("pyiceberg", "iceberg", "parquet"),
        ("duckdb", "arraylake", "dataframe"),
        ("duckdb", "arraylake", "parquet"),
        ("pyiceberg", "arraylake", "arrow"),
        ("pyiceberg", "arraylake", "parquet"),
    ],
)
async def test_every_engine_renders_clean_script(cat, engine, route, output):
    catalog = "arraylake" if route == "arraylake" else None
    route = "iceberg" if catalog else route
    r = await _plan(
        cat,
        tables=["NC021203", "ADPUPA"],
        start="2024-07-14",
        end="2024-07-15",
        columns=["OBS_TIME", "LAT", "LON", "cycle"],
        route=route,
        engine=engine,
        output=output,
        catalog=catalog,
    )
    assert r["plan"]["route"] == route
    assert r["script"].startswith("# /// script")
    review = await L.review_snippet(cat, r["script"])
    assert review["ok"], review["findings"]
    assert not [f for f in review["findings"] if f["severity"] == "warning"], review["findings"]


async def test_engine_route_mismatch(cat):
    with pytest.raises(ValueError, match="isn't offered"):
        await P.plan_read(cat, ["NC021203"], "2024-07-14", "2024-07-14", route="iceberg", engine="polars")


async def test_plan_id_is_stable(cat):
    a = await P.plan_read(cat, ["NC021203"], "2024-07-14", "2024-07-14")
    b = await P.plan_read(cat, ["NC021203"], "2024-07-14", "2024-07-14")
    assert a["plan"]["plan_id"] == b["plan"]["plan_id"]


async def test_arraylake_catalog(cat):
    r = await _plan(cat, tables=["ADPUPA"], start="2024-07-14", end="2024-07-14", catalog="arraylake")
    plan = r["plan"]
    assert plan["route"] == "iceberg" and plan["iceberg_catalog"]["name"] == "arraylake"
    assert plan["reads"][0]["arraylake_identifier"] == ["nnja-ai-v2", "conv", "prepbufr", "adpupa"]
    assert 'al."nnja-ai-v2.conv.prepbufr"."adpupa"' in r["script"]
    assert "SUPPORT_NESTED_NAMESPACES true" in r["script"] and "ACCESS_DELEGATION_MODE 'none'" in r["script"]
    assert "metadata_location" not in r["script"]  # no tables.json lookup
    assert any("does not mirror every table" in w for w in plan["warnings"])
    assert "nnja://docs/access/arraylake" in r["docs"]

    py = await _plan(
        cat, tables=["ADPUPA"], start="2024-07-14", end="2024-07-14", catalog="arraylake", engine="pyiceberg"
    )
    assert "get_iceberg(ARRAYLAKE_ORG)" in py["script"] and "RoutedFileIO(tbl.io, tbl.location())" in py["script"]
    assert 'requires-python = ">=3.12"' in py["script"]


async def test_static_catalog_is_unchanged(cat):
    r = await _plan(cat, tables=["ADPUPA"], start="2024-07-14", end="2024-08-20", engine="duckdb")
    assert r["plan"]["iceberg_catalog"]["name"] == "static"
    assert "iceberg_scan('{metadata}')" in r["script"] and "ARRAYLAKE" not in r["script"]


async def test_arraylake_catalog_needs_iceberg_route(cat):
    with pytest.raises(ValueError, match="Iceberg route"):
        await P.plan_read(cat, ["ADPUPA"], "2024-07-14", "2024-07-14", route="parquet", catalog="arraylake")
    with pytest.raises(ValueError, match="catalog must be"):
        await P.plan_read(cat, ["ADPUPA"], "2024-07-14", "2024-07-14", catalog="glue")
