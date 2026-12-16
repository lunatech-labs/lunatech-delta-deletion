package com.lunatech.deltadeletion

import java.nio.file.{Path, Paths}

/** Everything one benchmark run needs. Built from a scale preset plus `key=value` overrides. */
final case class Settings(
    scale: String,
    rows: Long,
    users: Int,
    batches: Seq[Int],
    lookups: Int,
    runs: Int,
    fileKb: Long,
    designs: Seq[String],
    seed: Long,
    dataDir: Path,
    resultsDir: Path,
    keepUi: Boolean
) {
  def basePath: String = dataDir.resolve("base").toAbsolutePath.toString
  def tablePath(design: String): String = dataDir.resolve("tables").resolve(design).toAbsolutePath.toString

  /** The largest batch. Its users stay erased after the benchmark; the other batches are undone. */
  def mainBatch: Int = batches.max

  /** The users erased in a batch of `n`: spread evenly over all ids, like requests from random users.
    * Consecutive ids would favour the clustered designs, which store consecutive ids in the same file.
    */
  def erasedUserIds(n: Int): Seq[String] = (0 until n).map(i => Settings.userId(i * (users / n)))

  /** Users looked up by the read benchmark: spread over all ids, never one erased by the main batch. */
  def lookupUserIds: Seq[String] = {
    val erased = erasedUserIds(mainBatch).toSet
    (0 until lookups).map { i =>
      val id = Settings.userId(i * (users / lookups) + 1)
      if (erased.contains(id)) Settings.userId(i * (users / lookups) + 2) else id
    }
  }
}

object Settings {

  /** Shared with the generator, so erased ids match generated ids. */
  val UserIdFormat = "user-%07d"

  def userId(i: Int): String = UserIdFormat.format(i)

  /** Same ratios at every scale: 100 events per user, about 160 files per table.
    * Batches: one user (a single request) and 0.5% of all users (requests collected over a period).
    */
  private val presets: Map[String, Settings] = Map(
    "tiny" -> preset("tiny", rows = 20000L, users = 200, fileKb = 64),
    "small" -> preset("small", rows = 1000000L, users = 10000, fileKb = 256),
    "full" -> preset("full", rows = 20000000L, users = 200000, fileKb = 4096)
  )

  private def preset(scale: String, rows: Long, users: Int, fileKb: Long): Settings =
    Settings(
      scale = scale,
      rows = rows,
      users = users,
      batches = Seq(1, users / 200).distinct,
      lookups = 20,
      runs = 3,
      fileKb = fileKb,
      designs = Designs.ids,
      seed = 42L,
      dataDir = Paths.get("data", scale),
      resultsDir = Paths.get("results", scale),
      keepUi = false
    )

  /** Parses `key=value` arguments. `scale` picks the preset, every other key overrides one field. */
  def parse(args: Seq[String]): Either[String, Settings] = {
    val kv = args.map(_.split("=", 2)).collect { case Array(k, v) => k -> v }.toMap
    val unknown = kv.keySet -- knownKeys
    val scale = kv.getOrElse("scale", "small")
    if (unknown.nonEmpty) Left(s"Unknown argument(s): ${unknown.mkString(", ")}. Known: ${knownKeys.mkString(", ")}")
    else
      presets.get(scale) match {
        case None => Left(s"Unknown scale '$scale'. Use one of: ${presets.keys.mkString(", ")}")
        case Some(p) => applyOverrides(p, kv)
      }
  }

  private val knownKeys: Set[String] = presets("small").productElementNames.toSet

  private def applyOverrides(p: Settings, kv: Map[String, String]): Either[String, Settings] =
    try {
      def opt[A](key: String, default: A)(parse: String => A): A = kv.get(key).fold(default)(parse)
      def list(v: String): Seq[String] = v.split(",").map(_.trim).toSeq
      val s = p.copy(
        rows = opt("rows", p.rows)(_.toLong),
        users = opt("users", p.users)(_.toInt),
        batches = opt("batches", p.batches)(list(_).map(_.toInt).distinct),
        lookups = opt("lookups", p.lookups)(_.toInt),
        runs = opt("runs", p.runs)(_.toInt),
        fileKb = opt("fileKb", p.fileKb)(_.toLong),
        designs = opt("designs", p.designs)(list),
        seed = opt("seed", p.seed)(_.toLong),
        dataDir = opt("dataDir", p.dataDir)(Paths.get(_)),
        resultsDir = opt("resultsDir", p.resultsDir)(Paths.get(_)),
        keepUi = opt("keepUi", p.keepUi)(_.toBoolean)
      )
      validate(s)
    } catch { case e: IllegalArgumentException => Left(s"Invalid value: ${e.getMessage}") }

  private def validate(s: Settings): Either[String, Settings] = {
    val unknownDesigns = s.designs.filterNot(Designs.ids.contains)
    if (unknownDesigns.nonEmpty)
      Left(s"Unknown design(s): ${unknownDesigns.mkString(", ")}. Known: ${Designs.ids.mkString(", ")}")
    else if (s.batches.isEmpty || s.batches.exists(n => n < 1 || n * 2 > s.users))
      Left("every batch must be between 1 and half of users")
    else if (s.lookups < 1 || s.lookups * 2 > s.users) Left("lookups must be between 1 and half of users")
    else if (s.runs < 1) Left("runs must be at least 1")
    else if (s.fileKb < 1) Left("fileKb must be at least 1")
    else Right(s)
  }
}
