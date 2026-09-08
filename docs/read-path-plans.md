# Plans built on the read path

Two workflows the segment reader makes possible, and what each still needs. Both are written
against the spike in `com.rovio.ingest.reader`, not against a finished read path.

Before either: Druid's own compaction task already does re-rollup and can drop dimensions, without
Spark. The reason to do this in Spark is having Spark capacity and no indexing capacity, or a
transform too complex for a compaction spec. If neither applies, use compaction.

## Shared prerequisites

Both plans need these; neither can be built correctly without them.

### 1. Expose the source aggregators

`QueryableIndex.getMetadata()` carries the `AggregatorFactory[]` the segment was built with, plus
its query granularity and rollup flag. `DruidSegmentReader` currently drops it. Without it, a
re-aggregation has to guess how each metric combines, and guessing is wrong often enough to matter
(see the combining rules below).

Surface it as a side channel on the scan — a `druid.read.metadata` option that returns the
aggregator specs as JSON, or a static helper that returns them for an interval.

### 2. Merge schemas across segments

`SegmentSchema.infer` reads `segments.get(0)`. Druid allows segments of one datasource to differ in
columns, so a rewrite driven by a one-segment schema silently drops whatever the first segment
happened not to have. Merge the row signatures of all segments in the interval, with a documented
conflict rule (widen numeric types, fail on genuinely incompatible ones).

For the TTL plan this is not optional: old intervals are exactly where schemas drift.

### 3. Pin the segment list

`DruidScan.planInputPartitions` queries the metadata store when the plan is built. Reading and
writing the same datasource in one job means a task retry can re-plan *after* the write published a
new version, and read its own output. Resolve the segment list once on the driver, pass the
resolved ids into the partitions, and never re-resolve.

Belt and braces: stage the transformed data (Parquet) before writing to Druid, so the write is a
separate job over immutable input. Recommended for anything scheduled.

### 4. Complex columns on write

`FieldType.from` (`src/main/java/com/rovio/ingest/model/FieldType.java`) throws
`Unsupported Type BinaryType`, and `SegmentSpec.from` runs every non-excluded column through it.
Sketch columns therefore read back fine (as bytes) but cannot be written back at all.

Needs a `COMPLEX` field type carrying the Druid type name, `TaskDataWriter.parse` passing the bytes
through, and a metrics spec that names the matching merge aggregator (`thetaSketchMerge` and
friends). Note the shaded jar relocates `org.apache.datasketches`, so anything that touches sketch
internals has to live inside the connector and expose only bytes.

Until this exists, both plans are limited to datasources with no complex metrics.

### 5. Interval-scoped overshadowing

`MetadataUpdater`'s `SELECT_UNUSED_OLD_SEGMENTS` marks every used segment of the datasource with a
lower version as unused, with no interval bound. That is right for a full reload and destructive
for a per-interval rewrite — rewriting one day with `druid.datasource.init=true` would unused every
other day of the datasource.

The good news is that nothing needs marking: publishing a higher version for the same interval
overshadows the old segments in the timeline, and Druid's coordinator marks overshadowed segments
unused on its own. So the rule is a documented one — per-interval rewrites must not set
`datasource.init` — plus a guard that rejects the combination of `datasource.init` and a read
interval, rather than new SQL.

## Plan 1: read -> aggregate -> write

Re-rollup an existing datasource: coarser time granularity, fewer dimensions, or both.

```
read(interval) -> drop/derive columns -> groupBy(truncated __time, kept dims) -> agg -> write
```

### Combining pre-aggregated rows

Rows come back already aggregated, so the second aggregation must use the *combining* function, not
the original one. Getting this table wrong produces plausible, wrong numbers:

| Source aggregator | Combine with |
| --- | --- |
| `longSum`, `doubleSum` | sum |
| `min` / `max` | min / max |
| `count` | **sum**, not count |
| `thetaSketch`, `HLLSketch`, quantiles | union / merge |
| an average stored as one column | not derivable — needs sum and count kept separately |

Derive this from the source aggregators (prerequisite 1) rather than from the Spark column types.
Refuse to run rather than fall back to a default when a metric's combining function is unknown.

### Steps

**Phase A — different target datasource, no complex metrics.** Read, group, write to a new
datasource. No overshadowing, no self-reference, so none of the atomicity problems apply. Needs
prerequisites 1 and 2 only. This is the useful first milestone and is worth shipping alone.

**Phase B — rewrite in place.** Same datasource, higher version, prerequisites 3 and 5. Stage to
Parquet between read and write. Verify on a copy of a datasource before trusting it.

**Phase C — sketches.** Prerequisite 4, plus a Spark aggregator that unions sketch bytes. This is
the largest piece and only pays off if the datasources being re-rolled actually carry sketches.

### Verification

The round trip in `DruidSegmentReadTest` extends naturally: write a known dataset, re-roll it to a
coarser granularity, read back, compare against the same aggregation computed in Spark over the
original CSV. Add a case where the source is already rolled up, since that is where the combining
rules bite.

## Plan 2: column-level TTL

Drop columns from segments older than a retention threshold, keeping the rest of the data.

```
for each interval older than TTL:
    read(interval) -> drop(columns) -> re-aggregate -> write with a new version
```

### It is Plan 1 with a column subset

Dropping a dimension changes the grain. Rows that were distinct only by the dropped dimension
collapse, so the rewrite must re-aggregate on the remaining dimensions — otherwise the datasource
gets duplicate rows at the same key, and every query that does not aggregate returns more rows than
before. Same combining rules, same prerequisites. Build Plan 1 first; this is a configuration of it.

Dropping a *metric* is simpler: no regrouping needed, just omit the column.

### What is specific to TTL

**Coverage must be complete.** Overshadowing is per interval and per partition set. If the rewrite
covers only part of an old segment's interval, the old segment stays live for the remainder and the
dropped column is still queryable there. Drive the job off the segment intervals actually present,
not off a calendar.

**The data is not gone.** Overshadowed segments keep their files, including the dropped column's
bytes, until a Druid kill task removes them. If this TTL exists for privacy or compliance rather
than cost, the plan has to include the kill step and a check that it ran, and the retention window
must be measured from the kill, not the rewrite.

**Idempotency.** The job will be re-run on intervals already processed. Cheapest marker is the
written schema itself: skip an interval whose merged schema already lacks the columns. That reads
metadata for every candidate interval, which is fine at daily granularity.

**Cost.** Every processed interval is a full read plus a full write. Run it incrementally, oldest
first, with a cap on intervals per run, and expect it to be a scheduled job rather than a one-shot.

### Steps

1. Interval enumeration: list intervals with used segments older than the threshold, skipping
   already-rewritten ones. Needs prerequisite 2 for the skip check.
2. Dry run mode: report, per interval, which columns would be dropped and how many rows would
   collapse. Worth having before the first real run.
3. Rewrite one interval, verified end to end on a test datasource.
4. Loop with the per-run cap, plus the kill task step if deletion is the point.

## Suggested order

1. Prerequisites 1, 2, 3 — needed by everything, small.
2. Plan 1 Phase A — read, aggregate, write elsewhere. First externally useful milestone.
3. Prerequisite 5 guard, then Plan 1 Phase B — rewrite in place.
4. Plan 2 on top of it.
5. Prerequisite 4 and Plan 1 Phase C — sketches, only if needed.
