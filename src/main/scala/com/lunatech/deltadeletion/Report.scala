package com.lunatech.deltadeletion

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

/** Writes `results.csv` (raw numbers) and `report.md` (comparison tables) into the results directory. */
object Report {

  def write(s: Settings, results: Seq[Result]): Unit = {
    Files.createDirectories(s.resultsDir)
    writeFile(s.resultsDir.resolve("results.csv"), csv(results))
    writeFile(s.resultsDir.resolve("report.md"), markdown(s, results))
  }

  private def writeFile(path: Path, content: String): Unit =
    Files.write(path, content.getBytes(StandardCharsets.UTF_8))

  /** One row per design and batch size. Design-level columns repeat on every row of that design. */
  def csv(results: Seq[Result]): String = {
    val rows = for { r <- results; b <- r.batches; e = r.erasure } yield Seq[(String, Any)](
      "design" -> r.design, "title" -> r.title, "tableFiles" -> r.tableFiles,
      "writeMs" -> r.writeMs, "maintenanceMs" -> r.maintenanceMs,
      "batchUsers" -> b.users, "batchRows" -> b.rows, "deleteMedianMs" -> b.medianMs,
      "deleteMinMs" -> b.minMs, "deleteMaxMs" -> b.maxMs, "filesTouched" -> b.filesTouched,
      "bytesWritten" -> b.bytesWritten, "purgeMs" -> e.purgeMs, "vacuumMs" -> e.vacuumMs,
      "diskBytesBefore" -> e.diskBytesBefore, "diskBytesAfterVacuum" -> e.diskBytesAfterVacuum,
      "rowsLeftAfterDelete" -> e.rowsLeft, "rowsRecoverableAfterDelete" -> e.recoverableAfterDelete,
      "rowsRecoverableAfterVacuum" -> e.recoverableAfterVacuum, "avgLookupMs" -> r.reads.avgLookupMs,
      "fullScanMs" -> r.reads.fullScanMs
    )
    val header = rows.headOption.fold("")(_.map(_._1).mkString(","))
    (header +: rows.map(_.map(_._2).mkString(","))).mkString("", "\n", "\n")
  }

  /** Times depend on the machine: cores set Spark's parallelism, and so the file counts too. */
  private def machine: String = {
    val gb = Runtime.getRuntime.maxMemory / 1e9
    val container =
      if (Seq("/.dockerenv", "/run/.containerenv").exists(f => Files.exists(Paths.get(f)))) " (in a container)" else ""
    f"Machine: ${Runtime.getRuntime.availableProcessors} CPU cores, $gb%.1f GB Java heap, " +
      s"${sys.props("os.name")} ${sys.props("os.arch")}$container, Java ${sys.props("java.version")}, " +
      s"Spark ${org.apache.spark.SPARK_VERSION}."
  }

  def markdown(s: Settings, results: Seq[Result]): String = {
    val failed = results.filter(_.erasure.rowsLeft > 0).map(_.title)
    // Joined lines, not stripMargin: the tables themselves start with '|'.
    Seq(
      s"# Delta deletion benchmark: `${s.scale}` scale",
      "",
      s"${s.rows} events, ${s.users} users, files of about ${s.fileKb} KB. " +
        s"Each DELETE ran ${s.runs} times. Seed ${s.seed}.",
      machine,
      if (failed.isEmpty) "Every design returned 0 erased rows after DELETE."
      else s"WARNING: erased rows still visible after DELETE in: ${failed.mkString(", ")}",
      "",
      "## Deleting users",
      "",
      deletesTable(s, results),
      "",
      "Delete: median time, then the fastest and slowest run.",
      "\"Faster than plain\": plain table time divided by this design's time.",
      "\"Files touched\": files the DELETE rewrote, or marked with a deletion vector.",
      "",
      s"## Removing the data for good (${users(s.mainBatch)})",
      "",
      removalTable(results),
      "",
      "\"Recoverable\": rows an older table version still returns through time travel.",
      "",
      "## What the design costs the rest of the time",
      "",
      dailyCostTable(results),
      "",
      "\"Maintenance\" is a job that must run again as new data arrives.",
      ""
    ).mkString("\n")
  }

  /** The plain table's value divided by this one, e.g. "2.5x". */
  private def vsPlain(results: Seq[Result], value: Long, of: Result => Long): String =
    results.find(_.design == "plain").map(of).filter(_ > 0)
      .fold("n/a")(p => f"${p.toDouble / math.max(value, 1)}%.1fx")

  private def deletesTable(s: Settings, results: Seq[Result]): String = {
    def batchMs(n: Int)(r: Result): Long = r.batches.find(_.users == n).fold(0L)(_.medianMs)
    table(
      "Design" +: "Files in table" +: s.batches.flatMap(n => Seq(s"Delete ${users(n)}", "Faster than plain", "Files touched")),
      results.map { r =>
        r.title +: r.tableFiles.toString +: r.batches.flatMap { b =>
          Seq(s"${secs(b.medianMs)} (${secs(b.minMs)} to ${secs(b.maxMs)})", vsPlain(results, b.medianMs, batchMs(b.users)),
            b.filesTouched.toString)
        }
      }
    )
  }

  private def removalTable(results: Seq[Result]): String =
    table(
      Seq("Design", "Purge", "Vacuum", "Disk freed", "Erased rows recoverable after VACUUM"),
      results.map { r =>
        val e = r.erasure
        Seq(r.title, secsOrDash(e.purgeMs), secs(e.vacuumMs), mb(e.diskBytesFreed),
          if (e.recoverableAfterVacuum > 0) s"yes (${e.recoverableAfterVacuum} rows)" else "no")
      }
    )

  private def dailyCostTable(results: Seq[Result]): String =
    table(
      Seq("Design", "Write", "Maintenance (OPTIMIZE)", "Point lookup", "Faster than plain", "Full scan"),
      results.map { r =>
        Seq(r.title, secs(r.writeMs), secsOrDash(r.maintenanceMs), s"${r.reads.avgLookupMs} ms",
          vsPlain(results, r.reads.avgLookupMs, _.reads.avgLookupMs), s"${r.reads.fullScanMs} ms")
      }
    )

  private def table(header: Seq[String], rows: Seq[Seq[String]]): String =
    (header +: header.map(_ => "---") +: rows).map(_.mkString("| ", " | ", " |")).mkString("\n")

  private def users(n: Int): String = if (n == 1) "1 user" else s"$n users"
  private def secs(ms: Long): String = f"${ms / 1000.0}%.1f s"
  private def mb(bytes: Long): String = f"${bytes / 1024.0 / 1024.0}%.1f MB"
  private def secsOrDash(ms: Long): String = if (ms == 0) "-" else secs(ms)
}
