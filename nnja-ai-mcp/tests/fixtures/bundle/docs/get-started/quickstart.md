# Quickstart

Read one day of ATMS brightness temperatures, then scale up.

## Simple patterns that work

These need no knowledge of Parquet internals. Each one reads a single day lazily and only the columns it selects. The SQL and Python snippets are tested against the archive.

**DuckDB**

```sql
SELECT SAID, count(*) AS n
FROM read_parquet(
    'gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203/OBS_DATE=2024-07-1*/*.parquet',
    hive_partitioning = true)
GROUP BY SAID;
```

**Polars**

```python
import polars as pl

root = "gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203"
df = pl.scan_parquet(f"{root}/OBS_DATE=2024-07-14/*.parquet").select("OBS_TIME", "LAT", "LON", "SAID").collect()
print(df.height)  # 6,220,800 rows for this day
```

**DataFusion**

```python
from datafusion import SessionContext
from datafusion.object_store import GoogleCloud

ctx = SessionContext()
ctx.register_object_store("gs://", GoogleCloud(bucket_name="bb-nnja-ai-dev-v2"), "bb-nnja-ai-dev-v2")
ctx.register_parquet("atms", "gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203/OBS_DATE=2024-07-14/")
ctx.sql("SELECT SAID, count(*) AS n FROM atms GROUP BY SAID").show()
```

**R (arrow)**

```r
library(arrow)
ds <- open_dataset("gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203/")
ds |> dplyr::filter(OBS_DATE == "2024-07-14") |> dplyr::select(OBS_TIME, LAT, LON) |> dplyr::collect()
```

## Channel data

ATMS keeps its 22 channels together in one nested column, `ATMSCH`. Each of its fields
(`CHNM`, `TMBR`, …) is a list with one entry per channel. Select only the fields you need:

```python
import pyarrow.dataset as ds

dset = ds.dataset("gs://bb-nnja-ai-dev-v2/data/v2/atms/atms/NC021203/", format="parquet", partitioning="hive")
tbl = dset.to_table(
    filter=ds.field("OBS_DATE") == "2024-07-14",
    columns={"lat": ds.field("LAT"), "tb": ds.field("ATMSCH", "TMBR")},
)
```

## When to switch

Reading many months, or a range that crosses a schema change, is where the
[SDK or Iceberg](../choose-a-route/) pay off.
