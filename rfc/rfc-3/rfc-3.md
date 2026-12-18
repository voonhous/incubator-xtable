<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
# RFC-3: Iceberg deletion vectors for Hudi tables in the Iceberg table format

## Proposers

- TBD

## Approvers

- TBD

## Status

Draft for review. Nothing here is implemented yet.

This RFC is the Iceberg half of Hudi RFC-118 (deletion vectors for pluggable table formats). Hudi
RFC-118 defines a format-neutral interface, `DeletionVectorSupport`, and what Hudi core does with
it. This RFC designs how the Iceberg table format plugin implements that interface.

Code references are to the plugin in
[apache/incubator-xtable#1055](https://github.com/apache/incubator-xtable/pull/1055) and to Hudi
`55efad7` (master).

## Abstract

A Hudi merge-on-read (MOR) table using the Iceberg table format (`hoodie.table.format=ICEBERG`)
stores every delete twice today. Hudi writes it to a delete block in a log file, and at commit the
plugin reads the logs back and writes the same positions as an Iceberg V3 deletion vector (DV).

Hudi RFC-118 lets Hudi write DVs directly through an SPI. This RFC implements that SPI on Iceberg:
how a Hudi instant maps to an Iceberg snapshot, how a base file's DV is found in the manifests,
how DVs are read and written as Puffin blobs, how the plugin's commit validates against concurrent
table services, and how the plugin refuses tables it cannot read correctly.

## Background

### Today: two copies of every delete

With `hoodie.write.updates.as.deletes.and.inserts=true` (Hudi RFC-114), which the plugin requires
for MOR tables, Hudi writes an update as a delete of the old row plus an insert into a new base
file. So every Iceberg data file is a Hudi base file, and the log files hold only positional
deletes.

At commit, the `commit` hook of `IcebergTableFormat` (`IcebergTableFormat.java:157`) calls
`HudiPositionalDeleteExtractor` to read those positions back from the logs.
`IcebergDataFileUpdatesSync.writeDeletionVectors` (`:524`) then ORs them into the previous DV of
each data file, writes one Puffin file for the commit, and commits an Iceberg `RowDelta` (`:304`)
that replaces the old DVs.

This works, and the plugin's integration tests cover it, but each delete is written twice and read
back once.

### Iceberg deletion vectors

- A DV is a bitmap of deleted row positions in one data file, stored as a `deletion-vector-v1`
  blob in a Puffin file. The manifest entry records the Puffin path, `content_offset`,
  `content_size_in_bytes` and `referenced_data_file`.
- A data file has at most one DV per snapshot. A writer that deletes more rows replaces the DV
  with the union of the old and new positions.
- A DV holds positions only. It has no record keys and no ordering values.

### How a DV is found

Puffin files are only where the bits live. Iceberg finds a DV through its metadata, and opens a
Puffin file only once it knows the exact byte range to read (Figure 1):

1. **Snapshot.** The plugin maps the Hudi instant being read to an Iceberg snapshot. The snapshot
   points to one manifest list.
2. **Manifest list.** It lists the snapshot's manifests, with partition bounds for each one. Delete
   manifests whose bounds cannot match the partitions being read are skipped.
3. **Delete manifest.** Each entry is one DV, recording `referenced_data_file` (the full path of
   the base file it deletes from), the Puffin path, `content_offset` and `content_size_in_bytes`.
4. **Puffin file.** Reading the DV is one read of `content_size_in_bytes` bytes at
   `content_offset`. Nothing else in the Puffin file is needed.
5. **Positions.** The blob deserializes to the deleted row positions of that base file.

The link from a DV to its base file is `referenced_data_file`. The Puffin file name plays no part,
which is why one Puffin file can hold DVs for any number of file groups.

![DV lookup](dv-lookup.svg)

*Figure 1: steps 1 to 3 run on the driver and read only Iceberg metadata; steps 4 and 5 run on an
executor and read one byte range.*

## Goals

1. Implement every method of Hudi's `DeletionVectorSupport` on Iceberg, and the commit contract
   Hudi RFC-118 places on `HoodieTableFormat.commit`.
2. For tables with the Hudi DV property on, stop extracting positions from Hudi logs.
3. Keep today's behavior for tables without the property.
4. Keep the table readable by any Iceberg V3 engine after every commit.

## Non-goals

- Iceberg v2 position delete files and equality deletes. Only non-Hudi writers would add them, and
  the plugin refuses tables that contain them with a clear error.
- Tables that Iceberg engines also write to.
- Concurrent Hudi writers. The plugin supports a single writer (`IcebergActiveTimeline`).

## Implementation

### Mapping the SPI to Iceberg

| Hudi SPI | Iceberg |
|---|---|
| `DeletionVectorRef` | a plugin class holding the delete manifest entry's Puffin path, `content_offset`, `content_size_in_bytes` and `referenced_data_file`; Hudi carries it without reading these |
| `DeletionVectorRef.cardinality()` | the entry's record count |
| `DeletionVectorRef.deletesAllRows()` | the entry's record count equals the data file's record count |
| `DeletionVectorWriteResult` | the data file path and the ref of the blob the writer wrote for it |
| `ResolvedDeletionVectors.stateId` | the snapshot ID resolved against |
| DV file | a Puffin file |
| `DeletedPositions` | a `PositionDeleteIndex` deserialized from the blob |
| `DeletionVectorWriter` | `BaseDVFileWriter` |

### `resolve`

**Instant to snapshot.** Each snapshot the plugin commits records the Hudi instant in its summary
(`IcebergSnapshotInstants.recordedInstant`). `resolve` uses the latest snapshot in the current
ancestry whose recorded instant completed at or before the given instant. It throws when the
instant is older than the oldest retained snapshot, since the DVs of that point are no longer
known. An instant completed in Hudi but not yet published to Iceberg cannot be passed in: the
plugin's timeline reports it as pending (`IcebergActiveTimeline`).

**Lookup.** The plugin lists the file system today (`IcebergBackedTableMetadata` is a
`FileSystemBackedTableMetadata`), so there is no manifest read to share and `resolve` is its own
read of Iceberg metadata. With a million base files and a million DVs, matching is cheap; reading
the manifests is the cost. `resolve` keeps that down in three ways:

- **Prune by partition.** Only delete manifests whose partition bounds match the partition being
  loaded are read, so a query on a few partitions reads a small share of the entries.
- **Reuse Iceberg's matching.** The plugin plans through Iceberg's scan API
  (`newScan().useSnapshot(id).filter(...).planFiles()`). Iceberg's `DeleteFileIndex` builds the
  data-file-path-to-DV map in one pass, and each `FileScanTask` comes back with its DV attached.
  Each base file lookup is then O(1).
- **Cache per snapshot.** A snapshot's DVs never change, so the map can be cached, keyed by table
  identity and snapshot ID, with a size bound. The next snapshot changes only the DVs its commit
  replaced, and records which delete files it added and removed, so the cache can be updated
  rather than rebuilt.

An unpartitioned table gets no pruning: the first `resolve` reads every DV entry, and the cache
carries later reads. Compaction keeps the DV count down, since it removes a base file's DV, and
Iceberg's manifest rewrite keeps the manifest count down, which pruning depends on. None of this
has been measured yet.

`resolve` refuses a snapshot that holds a v2 position delete file or an equality delete for any of
the requested base files.

### `read`

One read of `content_size_in_bytes` bytes at `content_offset` of the Puffin file, all three taken
from the ref, deserialized as a `deletion-vector-v1` blob. It never reads manifests, so executors
stay off Iceberg metadata.

A ref points at a blob, not at a snapshot. So `read` also works on the ref a writer returned for a
commit that no snapshot records yet, which is what Hudi's index updates read (Hudi RFC-118,
Secondary index).

### `newWriter`

`BaseDVFileWriter` writes one Puffin file at the path Hudi gives, with the `.puffin` extension,
ORing new positions into the `previous` DV of each data file. Today the plugin writes Puffin files
at commit through Iceberg's `OutputFileFactory`, which places them at the table's data location,
the base path. With the property on, Puffin files are written by Hudi's append handles into the
per-instant directory Hudi chooses, and the plugin no longer writes them at commit.

### Commit

The `commit` hook reads the DV results and `stateId` from the in-memory `HoodieCommitMetadata`
(Hudi RFC-118, Write stats) and meets the commit contract with Iceberg's own validation:

- **Delta commits.** A `RowDelta` removes replaced DVs, adds new ones and adds new base files. It
  calls `validateFromSnapshot(stateId)`, `validateNoConflictingDeleteFiles()`,
  `validateDeletedFiles()`, and `validateDataFilesExist` for every data file it gives a DV to.
- **Compaction and clustering.** A `RewriteFiles` calls `validateFromSnapshot(stateId)`. Iceberg
  then refuses to replace a data file that gained a delete after that snapshot
  (`BaseRewriteFiles.validate` calls `validateNoNewDeletesForDataFiles`).

Today both validate from the current snapshot at commit (`IcebergDataFileUpdatesSync.java:304-332`
for the `RowDelta`, `:422-426` for the rewrite), which is enough only because the plugin computes
the DVs at commit. Both move to `stateId` for tables with the property on.

Hudi RFC-118 walks through the clustering race. At the Iceberg level: a delta commit adds a DV for
B1 in snapshot S5. Clustering, which resolved against S4 and rewrites B1, commits a `RewriteFiles`
validated from S4; Iceberg sees the new DV on B1 and fails the commit, and the plugin's timeline
reports the clustering instant as not published, so Hudi rolls it back. In the other order, the
delta commit's `validateDataFilesExist` fails because B1 is gone.

### A base file with every row deleted

Today a Hudi delete that leaves no row of a data file removes the file from Iceberg instead of
giving it a DV of all its rows (`IcebergDataFileUpdatesSync.java:271-275`). Hudi keeps the base
file until a compaction, a clustering or a clean replaces it, so later instants still name a file
Iceberg does not hold. Each of them passes only because the plugin recounts the deletes from the
file slice's log files (`HudiPositionalDeleteExtractor.holdsNoLiveRows`, `:279`).

A DV-only table has no log files to recount from. So for a table with the property on, the plugin
keeps the data file and commits the DV of all its rows that the append handle wrote. Every step
that follows is then an ordinary one:

| Step | With the data file kept |
|---|---|
| `resolve` | the file's scan task carries the DV, and the ref reports `deletesAllRows` |
| A later delete of its keys | the positions merge into the DV, and `validateDataFilesExist` passes |
| Compaction | a plain `RewriteFiles`; the DV goes with the data file |
| Rollback of the delete | the previous DV is restored; no data file has to be added back |

Every base file Hudi lists at an instant is then a data file of the snapshot `resolve` maps it to.
`resolve` returns an entry for each base file and throws for one the snapshot does not hold, which
is what Hudi RFC-118 asks of a format (Every base file gets an answer). For this to hold, the
plugin adds every base file of such a table to Iceberg, including one without rows, as it does for
MOR tables today (`IcebergTableFormat.java:525-544`).

This is not a new state for Iceberg readers. The spec allows a DV that covers every row. Iceberg's
Spark writer removes a whole file only when metadata alone proves that the delete matches it, and
writes a DV otherwise. The plugin already keeps a DV of all rows when an update replaces every row
of a file. The snapshot is still labelled a delete, as a `RowDelta` that only adds DVs is.

The cost is that Iceberg readers plan the data file and its DV until Hudi compacts the slice, and
the snapshot's total record count includes its rows until then. Hudi RFC-118 makes a slice whose
DV deletes all rows always qualify for compaction.

Tables without the property keep today's behavior.

### Rollback and expiry

- **Failed instant.** Hudi deletes the instant's Puffin directory; nothing reached Iceberg.
- **Completed commit.** The `rollback` hook restores the previous snapshot's DVs, instead of
  rebuilding them from logs as today (`HudiPositionalDeleteExtractor.positionsDeletedAfter`), since
  a DV-only table has no logs to rebuild from.
- **Expiry.** Puffin files go when Iceberg expires the last snapshot that references them, which
  the plugin does from the `archive` hook (`IcebergTimelineArchiver`). Whether its delete callback
  removes Puffin files today needs checking.

### Gating

Hudi RFC-118 gates DV-only tables with table version 10. The plugin, which has no release yet,
adds its own checks in `init`:

- It refuses a table with the Hudi DV property below table version 10.
- It refuses to run on a Hudi core without `getDeletionVectorSupport`, so it cannot be paired with
  a Hudi that ignores DVs.
- It requires Iceberg format version 3 for a table with the property on, as it does today for DVs.

Turning the property on for an existing two-copy table is safe: the plugin's DVs already include
every positional delete in the logs, and deletes are idempotent, so the old delete blocks can stay
until compaction removes them.

## Rollout/Adoption Plan

The phases follow Hudi RFC-118:

1. **Read.** `resolve` and `read`, validated on today's two-copy tables: each is read once through
   delete blocks and once through DVs only, and must return the same rows.
2. **Maintenance.** Commit validation from `stateId`, rollback from the previous snapshot, and the
   `init` checks.
3. **Write.** `newWriter`, and for tables with the property on, no position extraction from logs
   and no removal of a data file whose rows are all deleted.
4. **Optimizations.** Puffin files packed per task rather than per handle.

## Test Plan

- **Read parity:** on two-copy tables from the existing plugin tests, delete-block reads and
  DV-only reads return the same rows.
- **Cross-reader:** Spark with the Iceberg connector reads the same rows as Hudi after every step.
- **Snapshot mapping:** time travel across a DV replacement returns the earlier DV; `resolve` for an
  instant older than the oldest retained snapshot throws.
- **Commit validation:** a delta commit and clustering on the same data file, in both orders, so
  the later Iceberg commit fails and no delete is lost.
- **Fully deleted base file:** a delete of every row of a base file keeps the data file with a DV
  of all its rows, and Hudi and Iceberg both read no rows from it; a later delete of its keys, a
  compaction and a rollback of the delete all commit; `resolve` throws for a base file the
  snapshot does not hold.
- **Refusals:** a v2 position delete file or equality delete in the table; a DV-property table
  below version 10; a Hudi core without the SPI.
- **Regression:** the existing plugin DV tests pass unchanged on two-copy tables.

## Open questions

1. Should Hudi read `deletion-vector-v1` blobs itself? The blob is a portable Roaring64 bitmap and
   Hudi already depends on RoaringBitmap, so engines without the plugin could read DVs, at the cost
   of Hudi owning part of the Iceberg spec.
2. Should Puffin files be packed per task in phase 3 rather than phase 4? One file per handle is
   simpler but produces many small files.
3. Is `resolve` fast enough on large tables, especially unpartitioned ones? Measure before
   deciding on the cache bound or on the metadata table index Hudi RFC-118 lists as an option.
