package com.lunatech.deltadeletion

import io.delta.tables.DeltaTable
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import java.net.URI
import java.nio.file.{Files, Path, Paths}
import scala.jdk.StreamConverters._

/** One batch size: `users` erased in one DELETE, repeated `runs` times. */
final case class BatchResult(
    users: Int,
    rows: Long,
    medianMs: Long,
    minMs: Long,
    maxMs: Long,
    filesTouched: Long,
    bytesWritten: Long
)

/** The final DELETE of the main batch, followed until the data is physically gone. */
final case class Erasure(
    purgeMs: Long,
    vacuumMs: Long,
    diskBytesBefore: Long,
    diskBytesAfterVacuum: Long,
    rowsLeft: Long,
    recoverableAfterDelete: Long,
    recoverableAfterVacuum: Long
) {
  def diskBytesFreed: Long = diskBytesBefore - diskBytesAfterVacuum
}

final case class Reads(avgLookupMs: Long, fullScanMs: Long)

final case class Result(
    design: String,
    title: String,
    tableFiles: Long,
    writeMs: Long,
    maintenanceMs: Long,
    batches: Seq[BatchResult],
    erasure: Erasure,
    reads: Reads
)

/** Runs the erasure scenario on one design:
  *   1. write the table and run its maintenance job
  *   2. time a DELETE for every batch size, undoing each with RESTORE
  *   3. erase the main batch for good: DELETE, optional purge, VACUUM
  *   4. run read queries on what is left
  */
object Benchmark {

  def run(spark: SparkSession, s: Settings, design: Design): Result = {
    val path = s.tablePath(design.id)
    deleteDirectory(Paths.get(path))
    // Names the Spark jobs of each step in the Spark UI.
    def step(name: String): Unit = spark.sparkContext.setJobDescription(s"${design.id}: $name")

    step("write")
    val base = readDelta(spark, s.basePath)
    val writeMs = timed(design.write(spark, base, path))
    step("maintenance")
    val maintenanceMs = timedJob(design.maintain, spark, path)

    val table = DeltaTable.forPath(spark, path)
    table.vacuum(0) // drops the files OPTIMIZE replaced, so disk numbers start clean
    val tableFiles = table.detail().select("numFiles").head().getLong(0)
    val batches = s.batches.map { n =>
      step(s"delete $n users")
      measureBatch(table, path, s.erasedUserIds(n), s.runs)
    }
    table.vacuum(0) // drops the files of the undone deletes

    step("erase for good")
    val erasure = eraseForGood(spark, table, path, design, s.erasedUserIds(s.mainBatch))
    step("reads")
    val reads = readQueries(readDelta(spark, path), s.lookupUserIds)
    Result(
      design = design.id,
      title = design.title,
      tableFiles = tableFiles,
      writeMs = writeMs,
      maintenanceMs = maintenanceMs,
      batches = batches,
      erasure = erasure,
      reads = reads
    )
  }

  /** Wall-clock milliseconds of `action`. */
  def timed(action: => Unit): Long = {
    val start = System.nanoTime()
    action
    (System.nanoTime() - start) / 1000000L
  }

  def deleteDirectory(dir: Path): Unit =
    if (Files.exists(dir)) walk(dir)(_.sortBy(-_.getNameCount).foreach(Files.delete))

  private def measureBatch(table: DeltaTable, path: String, userIds: Seq[String], runs: Int): BatchResult = {
    val erased = isErased(userIds)
    val rows = table.toDF.where(erased).count()
    val version = currentVersion(table)
    def deleteAndUndo(): Long = {
      val ms = timed(table.delete(erased))
      table.restoreToVersion(version)
      ms
    }

    // The first run also records what the DELETE touched. Later runs only time it.
    val diskBefore = diskBytes(path)
    val firstMs = timed(table.delete(erased))
    val touched = filesTouchedByLastCommit(table)
    val written = diskBytes(path) - diskBefore
    table.restoreToVersion(version)

    val times = firstMs +: (2 to runs).map(_ => deleteAndUndo())
    BatchResult(userIds.size, rows, median(times), times.min, times.max, touched, written)
  }

  private def eraseForGood(
      spark: SparkSession,
      table: DeltaTable,
      path: String,
      design: Design,
      userIds: Seq[String]
  ): Erasure = {
    val erased = isErased(userIds)
    val version = currentVersion(table)
    val diskBefore = diskBytes(path)
    table.delete(erased)
    val rowsLeft = table.toDF.where(erased).count()
    val recoverableAfterDelete = rowsAtVersion(spark, path, version, erased)
    val purgeMs = timedJob(design.purge, spark, path)
    // RETAIN 0 HOURS: only safe on throwaway data, see README.
    val vacuumMs = timed(table.vacuum(0))
    val recoverableAfterVacuum = rowsAtVersion(spark, path, version, erased)
    Erasure(purgeMs, vacuumMs, diskBefore, diskBytes(path), rowsLeft, recoverableAfterDelete, recoverableAfterVacuum)
  }

  /** Average point lookup by userId, and median of 3 aggregations that read every row. */
  private def readQueries(df: DataFrame, userIds: Seq[String]): Reads = {
    def lookup(id: String): Unit = df.where(col("userId") === id).count()
    lookup(userIds.head) // warm-up
    val lookupsMs = timed(userIds.foreach(lookup))
    val fullScanMs = median((1 to 3).map(_ => timed(df.groupBy("country").count().collect())))
    Reads(lookupsMs / userIds.size, fullScanMs)
  }

  /** Erased rows an old version still returns through time travel.
    * shortcut: 0 as soon as any file of that version is gone, enough here because VACUUM removes exactly
    * the files that held erased rows. Count per surviving file if designs with partial rewrites are added.
    */
  private def rowsAtVersion(spark: SparkSession, path: String, version: Long, erased: Column): Long = {
    val old = spark.read.format("delta").option("versionAsOf", version).load(path)
    val readable = old.inputFiles.forall(f => Files.exists(Paths.get(new URI(f))))
    if (readable) old.where(erased).count() else 0L
  }

  /** Files the last commit rewrote, plus files that got a deletion vector instead. */
  private def filesTouchedByLastCommit(table: DeltaTable): Long = {
    val metrics = table.history(1).select("operationMetrics").head().getMap[String, String](0)
    Seq("numRemovedFiles", "numDeletionVectorsAdded", "numDeletionVectorsUpdated")
      .flatMap(metrics.get)
      .map(_.toLong)
      .sum
  }

  private def timedJob(job: Option[(SparkSession, String) => Unit], spark: SparkSession, path: String): Long =
    job.fold(0L)(j => timed(j(spark, path)))

  private def readDelta(spark: SparkSession, path: String): DataFrame = spark.read.format("delta").load(path)

  private def isErased(userIds: Seq[String]): Column = col("userId").isin(userIds: _*)

  private def currentVersion(table: DeltaTable): Long = table.history(1).select("version").head().getLong(0)

  private def median(values: Seq[Long]): Long = values.sorted.apply(values.size / 2)

  /** Data files on disk, live or not. The transaction log is excluded. */
  private def diskBytes(path: String): Long =
    walk(Paths.get(path)) { paths =>
      paths.filter(p => Files.isRegularFile(p) && !p.toString.contains("_delta_log")).map(Files.size).sum
    }

  private def walk[A](dir: Path)(f: Seq[Path] => A): A = {
    val stream = Files.walk(dir)
    try f(stream.toScala(Seq))
    finally stream.close()
  }
}
