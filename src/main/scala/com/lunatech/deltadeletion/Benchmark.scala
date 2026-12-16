package com.lunatech.deltadeletion

import io.delta.tables.DeltaTable
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import java.net.URI
import java.nio.file.{Files, Path, Paths}
import scala.jdk.StreamConverters._

/** One batch size: `users` erased in one DELETE, repeated `runs` times. Durations in milliseconds. */
final case class BatchResult(
    users: Int,
    rows: Long,
    medianMs: Long,
    minMs: Long,
    maxMs: Long,
    filesTouched: Long,
    bytesWritten: Long
)

/** Measurements for one design. Durations in milliseconds, sizes in bytes on disk. */
final case class Result(
    design: String,
    title: String,
    tableFiles: Long,
    writeMs: Long,
    maintenanceMs: Long,
    batches: Seq[BatchResult],
    purgeMs: Long,
    vacuumMs: Long,
    diskBytesBefore: Long,
    diskBytesAfterVacuum: Long,
    rowsLeftAfterDelete: Long,
    rowsRecoverableAfterDelete: Long,
    rowsRecoverableAfterVacuum: Long,
    avgLookupMs: Long,
    fullScanMs: Long
) {
  def diskBytesFreed: Long = diskBytesBefore - diskBytesAfterVacuum
}

/** Runs the whole erasure scenario on one design:
  *   1. write the table, run its maintenance job
  *   2. time a DELETE for every batch size, undoing each with RESTORE
  *   3. erase the main batch for good: DELETE, optional purge, VACUUM, time travel check
  *   4. run read queries on the result
  */
object Benchmark {

  def run(spark: SparkSession, s: Settings, design: Design): Result = {
    val path = s.tablePath(design.id)
    deleteDirectory(Paths.get(path))
    val base = spark.read.format("delta").load(s.basePath)

    val writeMs = timed(design.write(spark, base, path))
    val maintenanceMs = design.maintain.map(job => timed(job(spark, path))).getOrElse(0L)

    val table = DeltaTable.forPath(spark, path)
    // OPTIMIZE leaves the files it replaced on disk. Remove them so disk numbers start clean. Not timed.
    table.vacuum(0)
    val tableFiles = fileCount(table)
    val batches = s.batches.map(n => measureBatch(table, path, s.erasedUserIds(n), s.runs))
    table.vacuum(0) // removes the files written by the undone deletes

    val erasure = eraseForGood(spark, table, path, design, s.erasedUserIds(s.mainBatch))
    val (avgLookupMs, fullScanMs) = readQueries(spark.read.format("delta").load(path), s.lookupUserIds)

    Result(
      design = design.id,
      title = design.title,
      tableFiles = tableFiles,
      writeMs = writeMs,
      maintenanceMs = maintenanceMs,
      batches = batches,
      purgeMs = erasure.purgeMs,
      vacuumMs = erasure.vacuumMs,
      diskBytesBefore = erasure.diskBytesBefore,
      diskBytesAfterVacuum = erasure.diskBytesAfterVacuum,
      rowsLeftAfterDelete = erasure.rowsLeft,
      rowsRecoverableAfterDelete = erasure.recoverableAfterDelete,
      rowsRecoverableAfterVacuum = erasure.recoverableAfterVacuum,
      avgLookupMs = avgLookupMs,
      fullScanMs = fullScanMs
    )
  }

  private final case class Erasure(
      purgeMs: Long,
      vacuumMs: Long,
      diskBytesBefore: Long,
      diskBytesAfterVacuum: Long,
      rowsLeft: Long,
      recoverableAfterDelete: Long,
      recoverableAfterVacuum: Long
  )

  /** DELETE that is not undone, then purge and VACUUM, checking time travel after each step. */
  private def eraseForGood(
      spark: SparkSession,
      table: DeltaTable,
      path: String,
      design: Design,
      userIds: Seq[String]
  ): Erasure = {
    val erased = col("userId").isin(userIds: _*)
    val versionBeforeDelete = currentVersion(table)
    val diskBefore = diskBytes(path)
    table.delete(erased)
    val rowsLeft = table.toDF.where(erased).count()
    val recoverableAfterDelete = rowsAtVersion(spark, path, versionBeforeDelete, erased)
    val purgeMs = design.purge.map(job => timed(job(spark, path))).getOrElse(0L)
    // RETAIN 0 HOURS: removes old files right away. Only safe on throwaway data, see README.
    val vacuumMs = timed(table.vacuum(0))
    val recoverableAfterVacuum = rowsAtVersion(spark, path, versionBeforeDelete, erased)
    Erasure(purgeMs, vacuumMs, diskBefore, diskBytes(path), rowsLeft, recoverableAfterDelete, recoverableAfterVacuum)
  }

  /** Deletes the users `runs` times. After each run, RESTORE puts the table back as it was. */
  private def measureBatch(table: DeltaTable, path: String, userIds: Seq[String], runs: Int): BatchResult = {
    val erased = col("userId").isin(userIds: _*)
    val rows = table.toDF.where(erased).count()
    val version = currentVersion(table)
    def deleteAndUndo(): Long = {
      val ms = timed(table.delete(erased))
      table.restoreToVersion(version)
      ms
    }
    // First run also records what the DELETE touched; every run does the same work.
    val diskBefore = diskBytes(path)
    val firstMs = timed(table.delete(erased))
    val touched = filesTouchedByLastCommit(table)
    val written = diskBytes(path) - diskBefore
    table.restoreToVersion(version)
    val times = firstMs +: (2 to runs).map(_ => deleteAndUndo())
    BatchResult(userIds.size, rows, median(times), times.min, times.max, touched, written)
  }

  /** Files the last commit rewrote, plus files that got a deletion vector instead. */
  private def filesTouchedByLastCommit(table: DeltaTable): Long = {
    val metrics = table.history(1).select("operationMetrics").head().getMap[String, String](0)
    Seq("numRemovedFiles", "numDeletionVectorsAdded", "numDeletionVectorsUpdated")
      .flatMap(metrics.get)
      .map(_.toLong)
      .sum
  }

  private def currentVersion(table: DeltaTable): Long =
    table.history(1).select("version").head().getLong(0)

  private def median(values: Seq[Long]): Long = values.sorted.apply(values.size / 2)

  def timed(action: => Unit): Long = {
    val start = System.nanoTime()
    action
    (System.nanoTime() - start) / 1000000L
  }

  /** Point lookups by userId (averaged) and an aggregation that must read every row (median of 3). */
  private def readQueries(df: DataFrame, userIds: Seq[String]): (Long, Long) = {
    df.where(col("userId") === userIds.head).count() // warm-up, not timed
    val lookupsMs = timed(userIds.foreach(id => df.where(col("userId") === id).count()))
    val fullScanMs = median((1 to 3).map(_ => timed(df.groupBy("country").count().collect())))
    (lookupsMs / userIds.size, fullScanMs)
  }

  /** Time travel: how many erased rows an old version still returns.
    * shortcut: 0 as soon as any file of that version is gone, enough here because VACUUM removes exactly
    * the files that held erased rows. Count per surviving file if designs with partial rewrites are added.
    */
  private def rowsAtVersion(spark: SparkSession, path: String, version: Long, erased: Column): Long = {
    val old = spark.read.format("delta").option("versionAsOf", version).load(path)
    val readable = old.inputFiles.forall(f => Files.exists(Paths.get(new URI(f))))
    if (readable) old.where(erased).count() else 0L
  }

  private def fileCount(table: DeltaTable): Long =
    table.detail().select("numFiles").head().getLong(0)

  /** Bytes of data files on disk, live or not. The transaction log is excluded. */
  private def diskBytes(path: String): Long = {
    val stream = Files.walk(Paths.get(path))
    try
      stream
        .toScala(Seq)
        .filter(p => Files.isRegularFile(p) && !p.toString.contains("_delta_log"))
        .map(Files.size)
        .sum
    finally stream.close()
  }

  def deleteDirectory(dir: Path): Unit =
    if (Files.exists(dir)) {
      val stream = Files.walk(dir)
      try stream.toScala(Seq).sortBy(-_.getNameCount).foreach(Files.delete)
      finally stream.close()
    }
}
