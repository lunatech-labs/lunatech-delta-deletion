package com.lunatech.deltadeletion

import org.apache.spark.sql.SparkSession

/** Generates the data, runs every selected design, writes the report.
  *
  * Usage: `sbt "run scale=small"`, or `scale=full designs=plain,dv usersToDelete=500`.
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

      val results = Designs.all.filter(d => s.designs.contains(d.id)).map { design =>
        println(s"Running ${design.id}")
        val r = Benchmark.run(spark, s, design)
        println(s"  delete=${r.deleteMs}ms vacuum=${r.vacuumMs}ms freed=${r.diskBytesFreed}B lookup=${r.avgLookupMs}ms")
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
      // OPTIMIZE targets 1 GB files by default, which turns a test-sized table into one file and
      // hides any file skipping. Cap it so the table keeps many files, like a large production table.
      .config("spark.databricks.delta.optimize.maxFileSize", (s.optimizeMaxFileMb * 1024 * 1024).toString)
      // Allows VACUUM RETAIN 0 HOURS. Throwaway data only: never disable this on a real table.
      .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
      .getOrCreate()
}
