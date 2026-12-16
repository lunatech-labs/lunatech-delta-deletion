package com.lunatech.deltadeletion

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

/** Writes `results.csv` (raw numbers) and `report.md` (comparison tables) into the results directory. */
object Report {

  def write(s: Settings, results: Seq[Result]): Unit = {
    Files.createDirectories(s.resultsDir)
    if (!Files.isDirectory(s.resultsDir)) sys.error(s"Could not create ${s.resultsDir}")
    writeFile(s.resultsDir.resolve("results.csv"), csv(results))
    writeFile(s.resultsDir.resolve("report.md"), markdown(s, results))
  }

  private def writeFile(path: Path, content: String): Unit =
    Files.write(path, content.getBytes(StandardCharsets.UTF_8))

  def csv(results: Seq[Result]): String = {
    // Same order as the Result fields.
    val columns = Seq(
      "design", "title", "writeMs", "maintenanceMs", "deleteMs", "purgeMs", "vacuumMs",
      "filesBefore", "filesAfterDelete", "filesAfterVacuum",
      "diskBytesBefore", "diskBytesAfterDelete", "diskBytesAfterVacuum",
      "rowsDeleted", "rowsLeftAfterDelete", "rowsRecoverableAfterDelete", "rowsRecoverableAfterVacuum",
      "avgLookupMs", "fullScanMs"
    )
    val rows = results.map(r => r.productIterator.map(_.toString).mkString(","))
    (columns.mkString(",") +: rows).mkString("", "\n", "\n")
  }

  def markdown(s: Settings, results: Seq[Result]): String = {
    val plain = results.find(_.design == "plain")
    def ratio(value: Long, ref: Result => Long): String =
      plain.map(ref).filter(_ > 0).fold("n/a")(p => f"${p.toDouble / math.max(value, 1)}%.1fx")

    val erasure = table(
      Seq("Design", "Delete", "Faster than plain", "Written by DELETE", "Purge", "Vacuum", "Disk freed", "Erased rows recoverable after VACUUM"),
      results.map { r =>
        Seq(r.title, secs(r.deleteMs), ratio(r.deleteMs, _.deleteMs), mb(r.diskBytesAfterDelete - r.diskBytesBefore), dash(r.purgeMs)(secs), secs(r.vacuumMs),
          mb(r.diskBytesFreed), if (r.rowsRecoverableAfterVacuum > 0) s"yes (${r.rowsRecoverableAfterVacuum} rows)" else "no")
      }
    )
    val dailyCost = table(
      Seq("Design", "Write", "Maintenance (OPTIMIZE)", "Point lookup", "Faster than plain", "Full scan"),
      results.map { r =>
        Seq(r.title, secs(r.writeMs), dash(r.maintenanceMs)(secs), s"${r.avgLookupMs} ms",
          ratio(r.avgLookupMs, _.avgLookupMs), s"${r.fullScanMs} ms")
      }
    )
    val files = table(
      Seq("Design", "Files before", "Files after DELETE", "Files after VACUUM", "Disk before", "Disk after DELETE", "Disk after VACUUM"),
      results.map { r =>
        Seq(r.title, r.filesBefore.toString, r.filesAfterDelete.toString, r.filesAfterVacuum.toString,
          mb(r.diskBytesBefore), mb(r.diskBytesAfterDelete), mb(r.diskBytesAfterVacuum))
      }
    )
    val failed = results.filter(_.rowsLeftAfterDelete > 0).map(_.title)

    // Joined lines, not stripMargin: the tables themselves start with '|'.
    Seq(
      s"# Delta deletion benchmark: `${s.scale}` scale",
      "",
      s"${s.rows} events, ${s.users} users, ${s.usersToDelete} users erased in one DELETE " +
        s"(${results.headOption.fold(0L)(_.rowsDeleted)} rows). Seed ${s.seed}.",
      if (failed.isEmpty) "Every design returned 0 erased rows after DELETE."
      else s"WARNING: erased rows still visible after DELETE in: ${failed.mkString(", ")}",
      "",
      "## Erasing users",
      "",
      erasure,
      "",
      "\"Faster than plain\": plain table time divided by this design's time.",
      "\"Written by DELETE\": new data files the DELETE wrote. The old files stay on disk until VACUUM.",
      "\"Recoverable\": rows an older table version still returns through time travel.",
      "",
      "## What the design costs the rest of the time",
      "",
      dailyCost,
      "",
      "\"Maintenance\" is a job that must run again as new data arrives.",
      "",
      "## Files and disk usage",
      "",
      files,
      ""
    ).mkString("\n")
  }

  private def table(header: Seq[String], rows: Seq[Seq[String]]): String =
    (header +: header.map(_ => "---") +: rows).map(_.mkString("| ", " | ", " |")).mkString("\n")

  private def secs(ms: Long): String = f"${ms / 1000.0}%.1f s"
  private def mb(bytes: Long): String = f"${bytes / 1024.0 / 1024.0}%.1f MB"
  private def dash(ms: Long)(format: Long => String): String = if (ms == 0) "-" else format(ms)
}
