# Schema timeline

Each colour is a distinct Parquet schema (an *epoch*) within one table. A colour change marks
a schema change. This chart shows all 83 tables: 31 change schema at least once, and the other 52 keep
one schema (a single solid bar) from start to end. Groups start folded: click a group to unfold it, click a tank
to fold it again, and click a message type to open its catalog page.

<div class="bb-chart" data-chart="schema-epochs"></div>

## Reading the chart

- **Long bands** are stable eras, e.g. PREPBUFR `ADPSFC` from 2016-09-28 to today.
- **Thin slivers** are one-to-three-day departures, usually an upstream template switch on a
  single day (`ADPSFC` 2010-04-30 is the known example).
- **Metadata-only changes are not epochs.** Some days carry different BUFR descriptions for the
  same column (for example `UASDG.SST1` in `convbufr/adpupa` alternates between "SEA TEMPERATURE"
  and "SEA/WATER TEMPERATURE" from late 2019, depending on each day's embedded table). The columns
  and types are unchanged, so these days stay in one epoch; hover a bar to see how many metadata
  variants it spans.

Each type's catalog page lists its epochs with the columns added and removed at each change.

**Source.**

Built from the schema fingerprint recorded for every file in the archive's file index, re-keyed
by a content hash (names, types and nesting, all metadata removed). Changes are exact to the day.
