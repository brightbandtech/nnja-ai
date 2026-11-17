# Satellites and platforms

Which satellites and platforms are in the archive, and when. This is the interactive counterpart of the
sensor × satellite and conventional-observation figures on the
[NOAA PSL NNJA inventories](https://psl.noaa.gov/data/nnja_obs/), with observation counts instead of
presence-only bars.

## Satellites

Mean observations per day by satellite (`SAID`), by month, for every satellite message type. Groups start
folded: click a group to unfold its message types and satellites, click a message type to fold it again, and
click a satellite (or a cell) to open that message type's catalog page.

<div class="bb-chart" data-chart="satellites"></div>

## Conventional stations

Mean number of distinct stations reporting per day (station identifier `SID` for PREPBUFR, `RPID` for the
native tanks), by month.
For satellite-derived types (PREPBUFR `SATWND`, `ASCATW`, `QKSWND`, `WDSATR`, `SPSSMI` and the native ASCAT
tank) the identifier labels a report rather than a fixed station, so read those rows as distinct report IDs.

<div class="bb-chart" data-chart="stations" data-prefix="conv" data-open="all"></div>

**Source.**

One pass over the identifier columns of every archive file (`scripts/build_platform_inventory.py`):
observations per day by satellite or PREPBUFR report type, and distinct stations per day. Satellite names
come from the BUFR code table embedded in each file's footer; a few codes the table doesn't name are shown
as `SAID <code>`. PREPBUFR report-type (`TYP`) breakdowns are on each PREPBUFR type's catalog page.
