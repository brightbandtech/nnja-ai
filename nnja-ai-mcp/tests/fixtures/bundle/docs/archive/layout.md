# Archive layout

Every data file sits under a predictable path, partitioned by observation date.

```text
<root>/
  <group>/<tank>/<message type>/OBS_DATE=YYYY-MM-DD/<tank>.<type>.parquet
  <group>/<tank>/<message type>/OBS_DATE=YYYY-MM-DD/<tank>.<type>.hHH.parquet   # hourly types
```

| Part | Example | Notes |
| --- | --- | --- |
| `<group>` | `atms`, `conv`, `amv` | Broad family, matching the NOAA PSL sensor names |
| `<tank>` | `atms`, `prepbufr`, `convbufr/adpsfc` | NCEP tank. Conventional data has one extra level (`convbufr/adpsfc`), so path depth varies |
| `<message type>` | `NC021203`, `ADPSFC` | NCEP message type (`NCxxxyyy`); PREPBUFR uses its subset name |
| `OBS_DATE=` | `OBS_DATE=2024-07-14` | UTC observation date: every row's `OBS_TIME` falls on this day |

Examples:

```text
atms/atms/NC021203/OBS_DATE=2024-07-14/atms.NC021203.parquet
conv/convbufr/adpsfc/NC000001/OBS_DATE=2024-07-14/adpsfc.NC000001.parquet
conv/prepbufr/ADPSFC/OBS_DATE=2024-07-14/prepbufr.ADPSFC.parquet
iasi/mtiasi/NC021241/OBS_DATE=2024-07-14/mtiasi.NC021241.h00.parquet … h23.parquet
```

## Files

- **One file per day** for most types. `iasi`, `cris` and `gsrasr` write **one file per hour**
  (`hHH`). An hour with no observations writes no file.
- **A day with no rows** is still written, as an empty file with the type's schema, so date
  listings stay continuous.
- **Row groups carry min/max statistics and a page index.** Readers that filter on `OBS_TIME`
  can skip the row groups they don't need.

## What a file's footer tells you

Reading one footer, without the data, gives you:

| Footer key | Example |
| --- | --- |
| `bufr.description` | `MTYP 021-203 ATMS BRIGHTNESS TEMPERATURE DATA` |
| `debufr.version` | `0.8.0` (decoder version) |
| `contract.version` | `0` (`1` for `mtiasi` files rewritten without `SCRA`) |
| Per-column metadata | `NUMBER` (FXY), `DESCRIPTION`, `UNITS`, `SCAL`, `REFERENCE`, `BIT`, `code_table` |

## Provenance columns

Every row can be traced to its BUFR message.

| Column | Meaning |
| --- | --- |
| `SRC_FILENAME` | Source BUFR file, e.g. `gdas.20240714.t00z.atms.tm00.bufr_d` |
| `MSG_TYPE`, `MSG_DATE` | BUFR message type and message date |
| `MSG_IDX`, `SUBSET_IDX` | Message number in the file, and subset number in the message |

There is no separate cycle column. Parse it from `SRC_FILENAME`:

```python
df["cycle"] = df["SRC_FILENAME"].str.extract(r"\.(t\d{2}z)\.")
```

**Cycles span midnight.**

The `t00z` cycle file covers 21:00 the previous day to 03:00. Its rows land in two
`OBS_DATE` partitions, so a day's rows usually come from five cycle files.
