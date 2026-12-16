package com.lunatech.deltadeletion

import io.delta.tables.DeltaTable
import org.apache.spark.sql.SparkSession

/** Generates the data, runs every selected design, writes the report.
  *
  * Usage: `sbt "run scale=small"`, or `scale=full designs=plain,dv batches=1,10,1000`.
  */
object Main {

  def main(args: Array[String]): Unit =
    Settings.parse(args.toSeq) match {
      case Left(error) =>
        System.err.println(error)
        sys.exit(1)
      case Right(s) => run(s)
    }

  def run(s: Settings): Seq[Result] = {
    val spark = sparkSession(s)
    try {
      spark.sparkContext.uiWebUrl.foreach(url => println(s"Spark UI: $url"))
      spark.sparkContext.setJobDescription("generate base data")
      println(s"Generating ${s.rows} events for ${s.users} users")
      val start = System.nanoTime()
      DataGenerator.writeBase(spark, s)
      println(s"Base data written in ${(System.nanoTime() - start) / 1000000L} ms")
      spark.conf.set("spark.sql.files.maxRecordsPerFile", rowsPerFile(spark, s).toString)

      val results = Designs.all.filter(d => s.designs.contains(d.id)).map { design =>
        println(s"Running ${design.id}")
        val r = Benchmark.run(spark, s, design)
        r.batches.foreach { b =>
          println(s"  ${b.users} users: ${b.medianMs} ms, ${b.filesTouched}/${r.tableFiles} files")
        }
        r
      }
      Report.write(s, results)
      println(s"Report written to ${s.resultsDir.resolve("report.md")}")
      if (s.keepUi) {
        println("Done. The Spark UI stays up until you stop the program (Ctrl+C).")
        Thread.currentThread().join()
      }
      results
    } finally spark.stop()
  }

  /** Writes split files by row count only: the row count that gives files of about `fileKb`. */
  private def rowsPerFile(spark: SparkSession, s: Settings): Long = {
    val baseBytes = DeltaTable.forPath(spark, s.basePath).detail().select("sizeInBytes").head().getLong(0)
    math.max(1L, s.rows * s.fileKb * 1024 / baseBytes)
  }

  private def sparkSession(s: Settings): SparkSession =
    SparkSession
      .builder()
      .appName("delta-deletion")
      .master("local[*]")
      // Loopback: local mode needs no network, and this works on any laptop or container.
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.shuffle.partitions", "16")
      // Default 1 GB files would make a laptop-sized table one file. See README, "Why the files are small".
      .config("spark.databricks.delta.optimize.maxFileSize", (s.fileKb * 1024).toString)
      // Allows VACUUM RETAIN 0 HOURS. Never disable this on a real table.
      .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
      .getOrCreate()
}
