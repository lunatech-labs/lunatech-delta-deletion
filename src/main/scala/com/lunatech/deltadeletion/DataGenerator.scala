package com.lunatech.deltadeletion

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import java.nio.file.Paths

/** Generates the artificial dataset: activity events of a made-up app.
  *
  * Every user gets events on random days over one year. So the rows of one user are spread over
  * the whole table, the way real data lands when it is written day after day. This is the hard
  * case for deletion: erasing one user touches many files.
  *
  * The data is deterministic for a given seed: same rows on every machine.
  */
object DataGenerator {

  private val eventTypes = Seq("page_view", "click", "search", "add_to_cart", "purchase", "login", "logout")
  private val devices = Seq("ios", "android", "web", "desktop")
  private val countries = Seq("NL", "BE", "DE", "FR", "GB", "ES", "PT", "IT", "PL", "SE")
  private val attributeNames = Seq("duration_ms", "scroll_depth", "items", "price", "latency_ms", "battery", "zoom", "rating")
  private val attributesPerEvent = 5
  private val startEpochSeconds = 1735689600L // 2025-01-01T00:00:00Z
  private val days = 365

  // rand(seed) is seeded per partition, so a fixed partition count keeps the data identical on any machine.
  private val partitions = 16

  def generate(spark: SparkSession, s: Settings): DataFrame = {
    val seed = s.seed
    def pick(values: Seq[String], salt: Long): Column = {
      val arr = array(values.map(lit): _*)
      element_at(arr, (rand(seed + salt) * values.size).cast("int") + 1)
    }

    spark
      .range(0, s.rows, 1, partitions)
      .select(
        format_string(Settings.UserIdFormat, (rand(seed) * s.users).cast("int")).as("userId"),
        format_string("evt-%012d", col("id")).as("eventId"),
        timestamp_seconds(lit(startEpochSeconds) + (rand(seed + 1) * days * 86400).cast("long")).as("eventTime"),
        pick(eventTypes, 2).as("eventType"),
        pick(devices, 3).as("device"),
        pick(countries, 4).as("country"),
        array((0 until attributesPerEvent).map { i =>
          struct(
            pick(attributeNames, 10L + i).as("name"),
            round(rand(seed + 20 + i) * 1000, 2).as("value")
          )
        }: _*).as("attributes")
      )
  }

  /** Writes to an empty folder: an overwrite would keep old files on disk and skew the size estimate. */
  def writeBase(spark: SparkSession, s: Settings): Unit = {
    Benchmark.deleteDirectory(Paths.get(s.basePath))
    generate(spark, s).write.format("delta").save(s.basePath)
  }
}
