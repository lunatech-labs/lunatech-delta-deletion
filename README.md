# Deleting data from Delta Lake: which table design makes it fast?

A user asks to be forgotten. Their events sit in a Delta table with millions of other rows,
spread over a whole year of files. How long does the delete take, when is the data really
gone, and what does each table design cost the rest of the time?

This repository answers that with a benchmark you can run on a laptop.
It uses Apache Spark and Delta Lake (open source), generated data, and Docker Compose.
No cloud account is needed.

## Quick start

```bash
docker compose up --build          # small scale, about 1 million rows, a few minutes
cat results/small/report.md
```

Podman works the same way: `podman compose up --build`.

Full scale (20 million rows, the numbers in [`results/full`](results/full)):

```bash
SCALE=full HEAP=8g docker compose up --build
```

Full scale needs about 10 GB of memory for the container and 10 GB of disk.
On Docker Desktop or a Podman machine, raise the VM memory first.

While it runs, the Spark UI at <http://localhost:4040> shows every job, named by design and step
(for example `zorder: delete 1 users`). The SQL tab shows the files each query read.
The UI stops when the program ends. To keep it up afterwards, run `KEEP_UI=true docker compose up`
and stop it with Ctrl+C.

Pass any other setting as an argument:

```bash
docker compose run --rm benchmark scale=small designs=plain,dv batches=1,10,50
```

## What the benchmark does

1. Generates the dataset once (see [The data](#the-data)).
2. For every table design:
   1. Writes the table from the same data. Runs the design's maintenance job, if it has one.
   2. For every batch size (by default 1 user and 0.5% of users), deletes every row of those
      users with one `DELETE`. The `DELETE` runs `runs` times, with a `RESTORE` in between to
      undo it. The report shows the median, the fastest and the slowest run.
   3. Deletes the largest batch for good, then runs the purge job, if the design has one.
   4. Runs `VACUUM`, which removes files no longer part of the table.
   5. Checks through time travel whether an older table version still returns the erased rows.
   6. Runs point lookups by `userId` and one aggregation over all rows.
3. Writes `results/<scale>/results.csv` and `results/<scale>/report.md`.

The erased users are spread evenly over all user ids, like requests from random users.
Consecutive ids would favour the clustered designs, because clustering stores consecutive ids
in the same file.

## The table designs

| Design | What it changes | Why we test it |
| --- | --- | --- |
| `plain` | Nothing | Baseline |
| `partitioned` | One folder per event date | Common advice for fast deletes |
| `zorder` | `OPTIMIZE ZORDER BY (userId)` sorts rows so one user sits in few files | Delta reads and rewrites only those files |
| `dv` | Deletion vectors: a delete marks rows in a small side file, no rewrite | Fastest possible delete |
| `dv-purge` | Deletion vectors, then `REORG TABLE ... APPLY (PURGE)` | Removes the marked rows for real |
| `liquid` | Liquid clustering by `userId` | The newer replacement for partitioning and Z-order |
| `liquid-dv` | Liquid clustering and deletion vectors | The combination new managed tables often get by default |

Partitioning by `userId` itself is not tested. With 200,000 users it creates 200,000 folders of
about 100 rows each. Delta's guidance is to partition only on columns with few distinct values.

## What is measured

| Measure | Meaning |
| --- | --- |
| Write | Time to create the table from the generated data |
| Maintenance | `OPTIMIZE` time. It must run again as new data arrives |
| Delete | Time of the `DELETE`, for each batch size |
| Files touched | Files the `DELETE` rewrote, or marked with a deletion vector |
| Purge | Time of `REORG ... APPLY (PURGE)` (`dv-purge` only) |
| Vacuum | Time of `VACUUM` |
| Disk freed | Data file bytes on disk before the final delete minus after `VACUUM` |
| Recoverable after VACUUM | Erased rows an older version still returns through time travel |
| Point lookup | Average time to count the rows of one user |
| Full scan | Time of a `GROUP BY` over all rows |

## The data

The data is artificial: activity events of a made-up app.

| Column | Content |
| --- | --- |
| `userId` | `user-0000000` to `user-0199999`. The erasure key |
| `eventId` | Unique id |
| `eventTime` | Random second in 2025 |
| `eventType`, `device`, `country` | Picked at random from short lists |
| `attributes` | Array of 5 `(name, value)` structs, so the rows have a nested column like real payloads |

The user of each event is picked independently of its time. So the events of one user are
spread over the whole year and over almost every file. This is the hard case: data written
day after day, then erased by user.

The generator is deterministic: the same seed gives the same rows on every machine.

| Scale | Rows | Users | Batches (users per DELETE) | File size |
| --- | --- | --- | --- | --- |
| `tiny` | 20,000 | 200 | 1 | 64 KB |
| `small` | 1,000,000 | 10,000 | 1 and 50 | 256 KB |
| `full` | 20,000,000 | 200,000 | 1 and 1,000 | 4 MB |

### Why the files are small

A delete is fast when it touches few files. How many files it touches depends on two numbers:
the files in the table, and the users in one `DELETE`. A production table holds hundreds of
gigabytes in files of 100 MB to 1 GB, so thousands of files. A table that fits on a laptop
holds a few hundred megabytes. With production file sizes it has 1 to 10 files, and every
`DELETE` touches all of them, whatever the design.

So the benchmark scales the file size down with the data, to keep about 150 files per table.
Plain writes are split by row count (`spark.sql.files.maxRecordsPerFile`), and `OPTIMIZE` uses
the same target size (`spark.databricks.delta.optimize.maxFileSize`).

Small files have a cost of their own: more files to list and open. Compare designs with each
other within one run, not with the absolute times of a production table.

## Settings

Every setting is a `key=value` argument. `scale` picks the defaults above.

| Key | Default | Meaning |
| --- | --- | --- |
| `scale` | `small` | `tiny`, `small` or `full` |
| `rows`, `users` | from scale | Data size |
| `batches` | from scale | Comma-separated users per `DELETE`. The largest one is deleted for good |
| `lookups` | 20 | Point lookups to average |
| `runs` | 3 | `DELETE` repetitions per batch |
| `fileKb` | from scale | Target file size of writes and `OPTIMIZE` |
| `designs` | all | Comma-separated design ids |
| `seed` | 42 | Random seed of the generator |
| `dataDir`, `resultsDir` | `data/<scale>`, `results/<scale>` | Output folders |
| `keepUi` | `false` | `true` keeps the program and its Spark UI running after the report is written |

## Run without Docker

Needs JDK 17 or 21 and sbt.

```bash
sbt "run scale=small"
sbt test    # runs the whole pipeline on a tiny table and checks the results
```

## Safety note

The benchmark runs `VACUUM ... RETAIN 0 HOURS` and disables
`spark.databricks.delta.retentionDurationCheck.enabled` to do so. This is safe only on
throwaway data. On a real table it breaks running queries and time travel. The default
retention of 7 days exists for that reason.

## Not tested

- Cloud object storage. Everything runs on local disk.
- Concurrent writes during the delete.
- Many small deletes over time instead of one batch.
- Managed platforms (for example Databricks). Some of them add features, such as predictive
  optimization, that this benchmark does not cover.

## Versions

Spark 4.3.0, Delta Lake 4.5.0, Scala 2.13, Java 21.
