"""The Arraylake access page served at ``nnja://docs/access/arraylake``.

The docs-demo site has no page on Arraylake yet, so the bundle builder writes this one. The
placeholders are filled from the location's ``arraylake`` block in the manifest, so a renamed
namespace or org changes the page and every plan together.
"""

from __future__ import annotations

from typing import Any

PAGE_ID = "access/arraylake"
TITLE = "Read through Arraylake (Iceberg REST catalog)"

_PAGE = """\
# {title}

Every NNJA-AI v2 Iceberg table is also published as an **Arraylake table**, in Earthmover's Iceberg
REST catalog. A catalog means you don't need the `tables.json` index or a table's metadata path:
connect once, then address tables by name. Any engine that speaks the Iceberg REST protocol works.

| setting | value |
|---|---|
| catalog URI | `{endpoint}` |
| warehouse | `{org}` (the Arraylake org) |
| top-level namespace | `{namespace}` |
| token | an Arraylake API token (`ema_…`, set `ARRAYLAKE_TOKEN`) or your `arraylake auth login` session |

## Table names follow the archive layout

Each part of the data path becomes one nested namespace, and the message type becomes the
table. Every part is lowercase:

| data path | Arraylake identifier |
|---|---|
| `atms/atms/NC021203` | `{namespace}.atms.atms.nc021203` |
| `conv/convbufr/adpupa/NC002001` | `{namespace}.conv.convbufr.adpupa.nc002001` |
| `conv/prepbufr/ADPUPA` | `{namespace}.conv.prepbufr.adpupa` |

- **Use lowercase.** Nested namespace names are case-sensitive in Arraylake, and DuckDB, Spark and
  Trino lowercase unquoted names, so `NC002001` does not find `nc002001`.
- **The web app writes names with slashes.** It lists tables as paths under the top-level namespace
  (`conv/convbufr/adpupa/nc002001`). Engines need the dotted identifier.
- **Not every table may be mirrored yet.** `describe_table` gives the identifier. If a load fails with
  "no such table", use the static Iceberg catalog (`plan_read(..., catalog="static")`) or plain Parquet.

## Credentials: {cred_title}

{cred_text}

## Engines

Earthmover's docs list PyIceberg (through the `arraylake` client) first, as the simplest path, then
DuckDB, Spark, polars and pandas. `plan_read(..., route="iceberg", catalog="arraylake")` writes a
runnable script for `engine="pyiceberg"` or `engine="duckdb"`.

### PyIceberg (recommended)

```python
# pip install "arraylake[iceberg]>={min_version}"
from arraylake import Client

catalog = Client().get_iceberg("{org}")  # ARRAYLAKE_TOKEN, or your arraylake login
table = catalog.load_table(("{namespace}", "conv", "convbufr", "adpupa", "nc002001"))
{pyiceberg_io}df = table.scan(
    row_filter="OBS_TIME >= '2024-07-14T00:00:00+00:00' AND OBS_TIME < '2024-07-15T00:00:00+00:00'",
    selected_fields=("OBS_TIME", "LAT", "LON"),
).to_pandas()        # or .to_polars() / .to_arrow()
```

`OBS_TIME` is `timestamptz`, so give the time bounds with a `+00:00` offset.

### DuckDB

```sql
INSTALL iceberg; LOAD iceberg;
SET TimeZone = 'UTC';   -- otherwise TIMESTAMPTZ literals are read in your local zone
CREATE SECRET al (TYPE iceberg, TOKEN '<ARRAYLAKE_TOKEN>');
{duckdb_gcs}ATTACH '{org}' AS al (
    TYPE iceberg, SECRET al, ENDPOINT '{endpoint}',
    ACCESS_DELEGATION_MODE '{delegation}', SUPPORT_NESTED_NAMESPACES true);

SELECT OBS_TIME, LAT, LON
FROM al."{namespace}.conv.convbufr.adpupa".nc002001
WHERE OBS_TIME >= TIMESTAMPTZ '2024-07-14 00:00:00+00:00'
  AND OBS_TIME <  TIMESTAMPTZ '2024-07-15 00:00:00+00:00';
```

Without `SUPPORT_NESTED_NAMESPACES true`, DuckDB lists only top-level namespaces, so it doesn't see the tables.
Each nested namespace appears as one schema whose name contains dots, so quote it.

### Spark

Use the Iceberg REST catalog (`spark.sql.catalog.al.type=rest`) with `uri={endpoint}`,
`warehouse={org}` and `token=<ARRAYLAKE_TOKEN>`. Add the `iceberg-gcp-bundle` jar for GCS.
{spark_note}Address tables as `` al.`{namespace}`.conv.convbufr.adpupa.nc002001 ``. Backticks are
needed because of the hyphen.

### polars and pandas

Load the table with PyIceberg as above, then call `.to_polars()` or `.to_pandas()` on the scan. Don't use
`pl.scan_iceberg`: it fails on these tables because their Parquet files carry no Iceberg field IDs
(polars #24915).

### Other engines

Trino, Snowflake, ClickHouse and StarRocks connect with the same URI, warehouse and token. Use a static
bearer token: the OAuth2 client-credentials flow isn't supported.
"""

_OWN = (
    "own credentials for the data",
    "The catalog hands out storage credentials that cover only each table's own Iceberg metadata. "
    "The table's Parquet files stay where the archive keeps them ({parquet_root}), and the handed-out "
    "credentials can't read them. So read the data with your own access to that bucket "
    "(Google application-default credentials), and keep the catalog for names and metadata:\n\n"
    "- **PyIceberg:** route paths outside the table location to your own credentials (a small "
    "`FileIO` wrapper; `plan_read` scripts include one).\n"
    "- **DuckDB:** attach with `ACCESS_DELEGATION_MODE 'none'` and add a GCS secret from your own "
    "credentials.\n"
    "- **Spark / Trino:** don't send `X-Iceberg-Access-Delegation: vended-credentials`, and configure "
    "GCS credentials on the engine.",
)
_VENDED = (
    "handed out by the catalog",
    "The catalog hands out short-lived (1 hour) storage credentials for each table, including its data "
    "files, so you need only the Arraylake token. Engines that don't refresh the credentials should "
    "re-load the table for reads that run longer than an hour.",
)


def render(arraylake: dict[str, Any], parquet_root: str | None) -> tuple[str, str]:
    """Render the Arraylake access page for one location.

    Args:
        arraylake: The location's ``arraylake`` block from the manifest.
        parquet_root: The location's Parquet root, named on the page.

    Returns:
        (title, Markdown).
    """
    own = arraylake["data_credentials"] == "own"
    cred_title, cred_text = _OWN if own else _VENDED
    return TITLE, _PAGE.format(
        title=TITLE,
        endpoint=arraylake["endpoint"],
        org=arraylake["org"],
        namespace=arraylake["namespace"],
        min_version=arraylake["min_client_version"],
        cred_title=cred_title,
        cred_text=cred_text.format(parquet_root=f"`{parquet_root}`"),
        delegation="none" if own else "vended_credentials",
        duckdb_gcs="CREATE SECRET gcs (TYPE gcs, BEARER_TOKEN '<gcloud auth print-access-token>');\n" if own else "",
        pyiceberg_io="table.io = RoutedFileIO(table.io, table.location())  # see Credentials above\n" if own else "",
        spark_note=(
            "Leave out the `X-Iceberg-Access-Delegation` header and configure GCS credentials on Spark. "
            if own
            else "Set `spark.sql.catalog.al.header.X-Iceberg-Access-Delegation=vended-credentials`. "
        ),
    )
