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
      println(s"Generating ${s.rows} events for ${s.users} users")
      val generateMs = Benchmark.timed(DataGenerator.writeBase(spark, s))
      println(s"Base data written in $generateMs ms")
      // Writes split files by row count only. Pick the row count that gives files of about fileKb.
      val baseBytes = DeltaTable.forPath(spark, s.basePath).detail().select("sizeInBytes").head().getLong(0)
      val rowsPerFile = math.max(1L, s.rows * s.fileKb * 1024 / baseBytes)
      spark.conf.set("spark.sql.files.maxRecordsPerFile", rowsPerFile.toString)

      val results = Designs.all.filter(d => s.designs.contains(d.id)).map { design =>
        println(s"Running ${design.id}")
        val r = Benchmark.run(spark, s, design)
        r.batches.foreach(b => println(s"  ${b.users} users: delete=${b.medianMs}ms files touched=${b.filesTouched}/${r.tableFiles}"))
        r
      }
      Report.write(s, results)
      println(s"Report written to ${s.resultsDir.resolve("report.md")}")
      results
    } finally spark.stop()
  }

  def sparkSession(s: Settings): SparkSession =
    SparkSession
      .builder()
      .appName("delta-deletion")
      .master("local[*]")
      // Local mode needs no network: bind to loopback so it works on any laptop or container.
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.shuffle.partitions", "16")
      .config("spark.ui.enabled", "false")
      // OPTIMIZE targets 1 GB files by default, which turns a laptop-sized table into one file.
      // Smaller files keep the file count of a large production table, see README.
      .config("spark.databricks.delta.optimize.maxFileSize", (s.fileKb * 1024).toString)
      // Allows VACUUM RETAIN 0 HOURS. Throwaway data only: never disable this on a real table.
      .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
      .getOrCreate()
}
