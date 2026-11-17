# Metadata and inventories

Besides the data, the archive publishes a small set of metadata files. Use them to find out
what exists without reading data.

| File | Where | What it holds |
| --- | --- | --- |
| `partition_stats.json` | `_sidecars/<path>/OBS_DATE=…/` | One per type per day: rows, cycles present and missing, `day_complete`, `hours_written`, source files, obs-time range, schema fingerprint, decoder provenance |
| `tables.json` | `iceberg/v2/` | The Iceberg catalog: one entry per table with its metadata location, rows and files |
| `inventory/files.parquet` | `inventory/` | One row per data file: path, date, hour, rows, row groups, size, obs-time range, schema fingerprint |
| `inventory/partition_stats.parquet` | `inventory/` | Every `partition_stats.json` in one file. Query this instead of 350,000 small files |

## Is a day complete?

Read `partition_stats.json` for that day:

```json
{
  "rows_out": 6220800,
  "cycles_present": 5,
  "cycles_expected": 5,
  "missing_cycles": [],
  "day_complete": true,
  "hours_written": null
}
```

For hourly types, `hours_written` counts the hourly files (24 for a full IASI day).

## Not published

These are internal pipeline records, not part of the public archive: per-source-file
sidecars, the BUFR DX tables, decoder configuration, run reports and completion markers.
