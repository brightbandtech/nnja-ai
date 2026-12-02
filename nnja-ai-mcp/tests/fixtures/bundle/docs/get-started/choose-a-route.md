# Choose a route

There are three ways to read NNJA-AI. All three read the same Parquet files.

| You want to… | Use | Why |
| --- | --- | --- |
| Get one type's history into a dataframe with the least setup | **nnja-ai SDK** | Tuned read defaults, era caveats shown where you read |
| Scan a type across many years, or join tables, in your own engine | **Iceberg** (DuckDB, pyiceberg, Trino, DataFusion) | One table per type with a union schema across schema changes, and file pruning on `OBS_TIME` |
| Read a few days, from any language, with no catalog | **Plain Parquet** (DuckDB, Polars, DataFusion, PyArrow, R `arrow`) | Hive-partitioned files under a predictable path |
| Let an AI agent find and read data for you | **NNJA-AI MCP server** | Returns checked read plans and code; moves no data |

## Rules of thumb

- **A few days of one type:** plain Parquet is simplest. A lazy scan of one
  `OBS_DATE=` folder in Polars or DuckDB works well.
- **Years of one type:** use Iceberg or the SDK. Reading raw files across a
  [schema change](nnja://docs/explore/schema-timeline) means reconciling columns yourself.
- **Hyperspectral types (CrIS, IASI):** select only the columns you need. A day of
  `mtiasi` is about 3 GB across 24 hourly files.
- **Reproducibility:** record the date you accessed the data, and check the
  [update log](nnja://docs/archive/versions-and-updates) for later fixes.

**Measured read guidance.**

The engine-by-engine numbers (throughput, recommended thread counts, obstore vs gcsfs)
come from the read-recipes benchmark matrix. They will be filled in from that
benchmark, re-run on the public bucket.
