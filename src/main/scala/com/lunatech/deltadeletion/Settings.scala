package com.lunatech.deltadeletion

import java.nio.file.{Path, Paths}

/** Everything one benchmark run needs. Built from a scale preset plus `key=value` overrides. */
final case class Settings(
    scale: String,
    rows: Long,
    users: Int,
    usersToDelete: Int,
    lookups: Int,
    runs: Int,
    optimizeMaxFileMb: Long,
    designs: Seq[String],
    seed: Long,
    dataDir: Path,
    resultsDir: Path
) {
  def basePath: String = dataDir.resolve("base").toAbsolutePath.toString
  def tablePath(design: String): String = dataDir.resolve("tables").resolve(design).toAbsolutePath.toString

  private def deleteStep: Int = users / usersToDelete

  /** The users erased by the benchmark: spread evenly over all ids, like requests from random users.
    * Consecutive ids would favour the clustered designs, which store consecutive ids in the same file.
    */
  def deletedUserIds: Seq[String] = (0 until usersToDelete).map(i => Settings.userId(i * deleteStep))

  /** Users looked up by the read benchmark: spread over all ids, never an erased one. */
  def lookupUserIds: Seq[String] = (0 until lookups).map { i =>
    val id = i * (users / lookups) + 1
    Settings.userId(if (id % deleteStep == 0) id + 1 else id)
  }
}

object Settings {

  def userId(i: Int): String = f"user-$i%07d"

  /** Same ratios at every scale: 100 events per user, 0.5% of users erased. */
  private val presets: Map[String, Settings] = Map(
    "tiny" -> preset("tiny", rows = 20000L, users = 200, optimizeMaxFileMb = 1),
    "small" -> preset("small", rows = 1000000L, users = 10000, optimizeMaxFileMb = 4),
    "full" -> preset("full", rows = 20000000L, users = 200000, optimizeMaxFileMb = 64)
  )

  private def preset(scale: String, rows: Long, users: Int, optimizeMaxFileMb: Long): Settings =
    Settings(
      scale = scale,
      rows = rows,
      users = users,
      usersToDelete = users / 200,
      lookups = 20,
      runs = 3,
      optimizeMaxFileMb = optimizeMaxFileMb,
      designs = Designs.all.map(_.id),
      seed = 42L,
      dataDir = Paths.get("data", scale),
      resultsDir = Paths.get("results", scale)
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

  private val knownKeys =
    Set("scale", "rows", "users", "usersToDelete", "lookups", "runs", "optimizeMaxFileMb", "designs", "seed", "dataDir", "resultsDir")

  private def applyOverrides(p: Settings, kv: Map[String, String]): Either[String, Settings] =
    try {
      val s = p.copy(
        rows = kv.get("rows").map(_.toLong).getOrElse(p.rows),
        users = kv.get("users").map(_.toInt).getOrElse(p.users),
        usersToDelete = kv.get("usersToDelete").map(_.toInt).getOrElse(p.usersToDelete),
        lookups = kv.get("lookups").map(_.toInt).getOrElse(p.lookups),
        runs = kv.get("runs").map(_.toInt).getOrElse(p.runs),
        optimizeMaxFileMb = kv.get("optimizeMaxFileMb").map(_.toLong).getOrElse(p.optimizeMaxFileMb),
        designs = kv.get("designs").map(_.split(",").map(_.trim).toSeq).getOrElse(p.designs),
        seed = kv.get("seed").map(_.toLong).getOrElse(p.seed),
        dataDir = kv.get("dataDir").map(Paths.get(_)).getOrElse(p.dataDir),
        resultsDir = kv.get("resultsDir").map(Paths.get(_)).getOrElse(p.resultsDir)
      )
      validate(s)
    } catch { case e: NumberFormatException => Left(s"Not a number: ${e.getMessage}") }

  private def validate(s: Settings): Either[String, Settings] = {
    val unknownDesigns = s.designs.filterNot(id => Designs.all.exists(_.id == id))
    if (unknownDesigns.nonEmpty)
      Left(s"Unknown design(s): ${unknownDesigns.mkString(", ")}. Known: ${Designs.all.map(_.id).mkString(", ")}")
    else if (s.usersToDelete < 1 || s.usersToDelete * 2 > s.users)
      Left("usersToDelete must be between 1 and half of users")
    else if (s.lookups < 1 || s.lookups * 2 > s.users) Left("lookups must be between 1 and half of users")
    else if (s.runs < 1) Left("runs must be at least 1")
    else Right(s)
  }
}
