# What is NNJA-AI?

NNJA-AI re-publishes NOAA's NNJA observation archive in a form that analysis and ML tools read
directly. NOAA's archive stores NCEP BUFR "tank" files. NNJA-AI decodes each message type in
those files into Parquet, one column per BUFR element, and registers it as an Iceberg table.

## What you get

- **One table per message type.** A table is named by its group, tank and NCEP message type,
  for example `nnja_v2.atms_atms_nc021203` (ATMS brightness temperatures).
- **Every decoded value, unchanged.** Values match the BUFR exactly: no thinning, no QC filtering
  and no unit conversion. Column names keep the BUFR mnemonics (`TMBR`, `SAID`, `CLATH`).
- **A few columns we add.** `OBS_TIME`, `LAT` and `LON` are normalised across types. Provenance
  columns trace each row back to its BUFR message: `SRC_FILENAME`, `MSG_IDX`, `SUBSET_IDX`.
- **BUFR metadata in every file.** Each column's footer metadata carries its Table B descriptor
  (FXY), units, scale, reference, bit width and code table.

## What it covers

| Group | Contents | Tables |
| --- | --- | --- |
| `amsua`, `atms`, `mhs` | Microwave sounders (`1bamua`, `atms`, `1bmhs`) | 3 |
| `cris`, `iasi` | Hyperspectral infrared sounders (`crisf4`, `mtiasi`) | 2 |
| `geo`, `seviri` | Geostationary radiances (`ahicsr`, `gsrasr`, `sevasr`, `sevcsr`) | 4 |
| `gps` | GNSS radio occultation (`gpsro`) | 1 |
| `amv` | Atmospheric motion vectors (`satwnd`) | 31 |
| `conv` | Conventional obs: 16 `prepbufr` subsets and 26 native `convbufr` types | 42 |

## How it relates to NOAA's NNJA

NNJA-AI uses the same sensor and tank names as the
[NOAA PSL NNJA pages](https://psl.noaa.gov/data/nnja_obs/), and follows their guidance on
duplicate streams (for example `gsrasr` over `gsrcsr`, and `satwnd` over the EUMETSAT
`merged` AMVs). Partner acknowledgements and DOIs carry over to each type's page.

**Not yet included.**

Tranche 2 types (more sensors, and the pre-2008 history) are in preparation.
See [Versions and updates](nnja://docs/archive/versions-and-updates).
