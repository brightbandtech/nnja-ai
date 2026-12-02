# Versions and updates

**NNJA-AI is a living archive, versioned by access date.**

- **New days are appended** as the archive is extended forward.
- **Fixes overwrite data in place.** When we correct a decode, the earlier values are
  considered wrong and are not kept.
- **Every change is logged.** Each append, fix or backfill gets a time-stamped entry in the
  update log below, also published as `inventory/updates.json`.

## Citing and reproducing

1. **Record the date you accessed the data**, and cite it with the dataset DOI.
2. **To check whether your results are affected by later changes,** look for update-log
   entries after your access date that touch your tables and dates.
3. **If you need byte-for-byte reruns,** keep your own copy of the extract you used.

## Update log

| Published (UTC) | Table(s) | Observation dates | Kind | What changed |
| --- | --- | --- | --- | --- |
| *example* 2026-10-23 | all 83 | 2026-06-02 → 2026-10-01 | append | Forward fill to 2026-10-01 |
| *example* 2026-10-02 | `iasi/mtiasi/NC021241` | 2008-01-01 → 2026-06-01 | fix | `IASICHN.SCRA` dropped; exactly rebuildable from `SRAD` |

**Demo.**

The rows above are illustrative. At launch, the log is generated from the archive's
commit history plus a one-line reason recorded with each fix.

## Schema versions

The file layout and metadata columns follow a versioned contract. Each file's footer carries
`contract.version`. A breaking layout change bumps it and is announced here.

## Update cadence

v2.0 has no real-time stream. The archive is extended in periodic batches, each logged above.
