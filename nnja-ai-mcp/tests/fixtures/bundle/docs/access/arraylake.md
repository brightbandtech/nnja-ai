# Read through Arraylake (Iceberg REST catalog)

Every NNJA-AI v2 Iceberg table is also published as an **Arraylake table**, in Earthmover's Iceberg
REST catalog. A catalog means you don't need the `tables.json` index or a table's metadata path:
connect once, then address tables by name. Any engine that speaks the Iceberg REST protocol works.

| setting | value |
|---|---|
| catalog URI | `https://api.earthmover.io/iceberg` |
| warehouse | `brightband` (the Arraylake org) |
| top-level namespace | `nnja-ai-v2` |
| token | an Arraylake API token (`ema_…`, set `ARRAYLAKE_TOKEN`) or your `arraylake auth login` session |

## Table names follow the archive layout

Each part of the data path becomes one nested namespace, and the message type becomes the
table. Every part is lowercase:

| data path | Arraylake identifier |
|---|---|
| `atms/atms/NC021203` | `nnja-ai-v2.atms.atms.nc021203` |
| `conv/convbufr/adpupa/NC002001` | `nnja-ai-v2.conv.convbufr.adpupa.nc002001` |
| `conv/prepbufr/ADPUPA` | `nnja-ai-v2.conv.prepbufr.adpupa` |

- **Use lowercase.** Nested namespace names are case-sensitive in Arraylake, and DuckDB, Spark and
  Trino lowercase unquoted names, so `NC002001` does not find `nc002001`.
- **The web app writes names with slashes.** It lists tables as paths under the top-level namespace
  (`conv/convbufr/adpupa/nc002001`). Engines need the dotted identifier.
- **Not every table may be mirrored yet.** `describe_table` gives the identifier. If a load fails with
  "no such table", use the static Iceberg catalog (`plan_read(..., catalog="static")`) or plain Parquet.

## Credentials: own credentials for the data

The catalog hands out storage credentials that cover only each table's own Iceberg metadata. The table's Parquet files stay where the archive keeps them (`gs://bb-nnja-ai-dev-v2/data/v2`), and the handed-out credentials can't read them. So read the data with your own access to that bucket (Google application-default credentials), and keep the catalog for names and metadata:

- **PyIceberg:** route paths outside the table location to your own credentials (a small `FileIO` wrapper; `plan_read` scripts include one).
- **DuckDB:** attach with `ACCESS_DELEGATION_MODE 'none'` and add a GCS secret from your own credentials.
- **Spark / Trino:** don't send `X-Iceberg-Access-Delegation: vended-credentials`, and configure GCS credentials on the engine.

## Engines

Earthmover's docs list PyIceberg (through the `arraylake` client) first, as the simplest path, then
DuckDB, Spark, polars and pandas. `plan_read(..., route="iceberg", catalog="arraylake")` writes a
runnable script for `engine="pyiceberg"` or `engine="duckdb"`.

### PyIceberg (recommended)

```python
# pip install "arraylake[iceberg]>=1.9"
from arraylake import Client

catalog = Client().get_iceberg("brightband")  # ARRAYLAKE_TOKEN, or your arraylake login
table = catalog.load_table(("nnja-ai-v2", "conv", "convbufr", "adpupa", "nc002001"))
table.io = RoutedFileIO(table.io, table.location())  # see Credentials above
df = table.scan(
    row_filter="OBS_TIME >= '2024-07-14T00:00:00+00:00' AND OBS_TIME < '2024-07-15T00:00:00+00:00'",
    selected_fields=("OBS_TIME", "LAT", "LON"),
).to_pandas()  # or .to_polars() / .to_arrow()
```

`OBS_TIME` is `timestamptz`, so give the time bounds with a `+00:00` offset.

### DuckDB

```sql
INSTALL iceberg; LOAD iceberg;
SET TimeZone = 'UTC';   -- otherwise TIMESTAMPTZ literals are read in your local zone
CREATE SECRET al (TYPE iceberg, TOKEN '<ARRAYLAKE_TOKEN>');
CREATE SECRET gcs (TYPE gcs, BEARER_TOKEN '<gcloud auth print-access-token>');
ATTACH 'brightband' AS al (
    TYPE iceberg, SECRET al, ENDPOINT 'https://api.earthmover.io/iceberg',
    ACCESS_DELEGATION_MODE 'none', SUPPORT_NESTED_NAMESPACES true);

SELECT OBS_TIME, LAT, LON
FROM al."nnja-ai-v2.conv.convbufr.adpupa".nc002001
WHERE OBS_TIME >= TIMESTAMPTZ '2024-07-14 00:00:00+00:00'
  AND OBS_TIME <  TIMESTAMPTZ '2024-07-15 00:00:00+00:00';
```

Without `SUPPORT_NESTED_NAMESPACES true`, DuckDB lists only top-level namespaces, so it doesn't see the tables.
Each nested namespace appears as one schema whose name contains dots, so quote it.

### Spark

Use the Iceberg REST catalog (`spark.sql.catalog.al.type=rest`) with `uri=https://api.earthmover.io/iceberg`,
`warehouse=brightband` and `token=<ARRAYLAKE_TOKEN>`. Add the `iceberg-gcp-bundle` jar for GCS.
Leave out the `X-Iceberg-Access-Delegation` header and configure GCS credentials on Spark. Address tables as `` al.`nnja-ai-v2`.conv.convbufr.adpupa.nc002001 ``. Backticks are
needed because of the hyphen.

### polars and pandas

Load the table with PyIceberg as above, then call `.to_polars()` or `.to_pandas()` on the scan. Don't use
`pl.scan_iceberg`: it fails on these tables because their Parquet files carry no Iceberg field IDs
(polars #24915).

### Other engines

Trino, Snowflake, ClickHouse and StarRocks connect with the same URI, warehouse and token. Use a static
bearer token: the OAuth2 client-credentials flow isn't supported.
