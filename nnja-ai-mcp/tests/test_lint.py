import pytest

from nnja_ai_mcp.core import lint as L

pytestmark = pytest.mark.anyio


def rules(r):
    return {f["rule"] for f in r["findings"]}


async def test_select_star_without_window(cat):
    sql = "SELECT * FROM read_parquet('gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203/*/*.parquet')"
    r = await L.review_snippet(cat, sql)
    assert r["language"] == "sql"
    assert {"NNJA101", "NNJA102"} <= rules(r)
    assert not r["ok"]


async def test_unknown_table_path(cat):
    r = await L.review_snippet(cat, "x = 'gs://b/data/v2/atms/atms/NC021204/OBS_DATE=2024-07-14/'")
    assert "NNJA104" in rules(r)


async def test_private_surfaces(cat):
    code = "fs.exists('gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203/OBS_DATE=2024-07-14/_SUCCESS')"
    assert "NNJA103" in rules(await L.review_snippet(cat, code))


async def test_duckdb_2_api(cat):
    code = """
import duckdb
con = duckdb.connect()
n = con.sql("SELECT count(*) FROM read_parquet('gs://x/data/v2/atms/atms/NC021203/OBS_DATE=2024-07-14/*.parquet')").fetchone()
t = con.sql("SELECT LAT FROM t").arrow()
"""
    assert "NNJA110" in rules(await L.review_snippet(cat, code))


async def test_unknown_column_and_cycle(cat):
    code = """
import polars as pl
lf = pl.scan_parquet("gs://x/data/v2/atms/atms/NC021203/OBS_DATE=2024-07-14/*.parquet")
df = lf.select(pl.col("LATT"), pl.col("CYCLE")).collect()
"""
    r = await L.review_snippet(cat, code)
    assert {"NNJA105", "NNJA106"} <= rules(r)
    unknown = next(f for f in r["findings"] if f["rule"] == "NNJA105" and "LATT" in f["message"])
    assert "LAT" in unknown["fix"]


async def test_hourly_and_hyperspectral(cat):
    code = """
import pyarrow.parquet as pq
t = pq.read_table("gs://x/data/v2/iasi/mtiasi/NC021241/OBS_DATE=2024-07-14/mtiasi.NC021241.parquet", columns=["LAT"])
"""
    assert {"NNJA113", "NNJA108"} <= rules(await L.review_snippet(cat, code))


async def test_multi_epoch_glob_needs_union_by_name(cat):
    sql = "SELECT SAID FROM read_parquet('gs://x/data/v2/amv/satwnd/NC005030/OBS_DATE=2019-*/*.parquet')"
    assert "NNJA109" in rules(await L.review_snippet(cat, sql))


async def test_bare_partition_wildcard_is_a_multi_date_read(cat):
    sql = "SELECT TYP FROM read_parquet('gs://x/data/v2/conv/prepbufr/ADPUPA/*/*.parquet')"
    assert {"NNJA101", "NNJA109"} <= rules(await L.review_snippet(cat, sql))
    ok = sql.replace("')", "', union_by_name = true) WHERE OBS_TIME_EPOCH >= 1720915200")
    assert "NNJA109" not in rules(await L.review_snippet(cat, ok))


async def test_v1_sdk(cat):
    assert "NNJA112" in rules(await L.review_snippet(cat, "from nnja_ai import DataCatalog\n"))


async def test_clean_snippet(cat):
    sql = """SELECT OBS_TIME, LAT, LON
FROM read_parquet('gs://x/data/v2/atms/atms/NC021203/OBS_DATE=2024-07-14/*.parquet')"""
    r = await L.review_snippet(cat, sql)
    assert r["ok"] and not r["findings"] and r["executed"] is False


ATTACH = (
    "ATTACH 'brightband' AS al (TYPE iceberg, SECRET al, ENDPOINT 'https://api.earthmover.io/iceberg'{opts});\n"
    'SELECT OBS_TIME, LAT FROM al."nnja-ai-v2.conv.convbufr.adpupa".nc002001\n'
    "WHERE OBS_TIME >= TIMESTAMPTZ '2024-07-14 00:00:00+00:00' AND OBS_TIME < TIMESTAMPTZ '2024-07-15 00:00:00+00:00'"
)


async def test_arraylake_duckdb_attach(cat):
    bare = await L.review_snippet(cat, ATTACH.format(opts=""), "sql")
    assert {"NNJA120", "NNJA121"} <= rules(bare)
    assert bare["tables_referenced"] == ["conv/convbufr/adpupa/NC002001"]
    good = ATTACH.format(opts=", ACCESS_DELEGATION_MODE 'none', SUPPORT_NESTED_NAMESPACES true")
    assert not rules(await L.review_snippet(cat, good, "sql")) & {"NNJA120", "NNJA121", "NNJA124"}


async def test_arraylake_identifier_case_and_unknown(cat):
    code = 'catalog.load_table(("nnja-ai-v2", "conv", "convbufr", "adpupa", "NC002001"))'
    r = await L.review_snippet(cat, code)
    assert "NNJA122" in rules(r) and r["tables_referenced"] == ["conv/convbufr/adpupa/NC002001"]
    assert "NNJA104" in rules(await L.review_snippet(cat, 'catalog.load_table("nnja-ai-v2.atms.atms.nc999999")'))


async def test_arraylake_pyiceberg_without_own_credentials(cat):
    code = """
from arraylake import Client
t = Client().get_iceberg("brightband").load_table("nnja-ai-v2.conv.convbufr.adpupa.nc002001")
df = t.scan(row_filter="OBS_TIME >= '2024-07-14T00:00:00+00:00'", selected_fields=("LAT",)).to_pandas()
"""
    assert "NNJA121" in rules(await L.review_snippet(cat, code))
    routed = code.replace("df =", "t.io = RoutedFileIO(t.io, t.location())\ndf =")
    assert "NNJA121" not in rules(await L.review_snippet(cat, routed))


async def test_polars_scan_iceberg(cat):
    assert "NNJA123" in rules(await L.review_snippet(cat, "import polars as pl\nlf = pl.scan_iceberg(t)"))


async def test_local_zone_timestamp_literal(cat):
    sql = "SELECT LAT FROM t WHERE OBS_TIME >= TIMESTAMP '2024-07-14' AND OBS_TIME < TIMESTAMP '2024-07-15'"
    assert "NNJA124" in rules(await L.review_snippet(cat, sql, "sql"))
    assert "NNJA124" not in rules(
        await L.review_snippet(cat, "SET TimeZone = 'UTC';\n" + sql.replace("TIMESTAMP ", "TIMESTAMPTZ "), "sql")
    )


async def test_arraylake_docs_snippets_are_clean(cat):
    import re

    text = await cat.doc("access/arraylake")
    for lang, block in re.findall(r"```(python|sql)\n(.*?)```", text, re.S):
        r = await L.review_snippet(cat, block, lang)
        assert r["ok"], (lang, r["findings"])
