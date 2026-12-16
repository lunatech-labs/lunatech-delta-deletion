package com.lunatech.deltadeletion

import io.delta.tables.DeltaTable
import org.apache.spark.sql.functions.{col, to_date}
import org.apache.spark.sql.{DataFrame, SparkSession}

/** One way to lay out the same table.
  *
  * @param write    creates the table from the base data. Timed as "write".
  * @param maintain recurring job the design needs to keep its layout (OPTIMIZE). Timed as "maintenance".
  * @param purge    optional job run after a DELETE to physically rewrite the affected files.
  */
final class Design(
    val id: String,
    val title: String,
    val write: (SparkSession, DataFrame, String) => Unit,
    val maintain: Option[(SparkSession, String) => Unit] = None,
    val purge: Option[(SparkSession, String) => Unit] = None
)

object Designs {

  private val deletionVectors = Map("delta.enableDeletionVectors" -> "true")

  private def plainWrite(spark: SparkSession, base: DataFrame, path: String): Unit =
    base.write.format("delta").mode("overwrite").save(path)

  /** Writer that creates an empty table with properties and clustering first, then appends the data. */
  private def createThenAppend(properties: Map[String, String], clusterBy: Seq[String])(
      spark: SparkSession,
      base: DataFrame,
      path: String
  ): Unit = {
    val builder = properties.foldLeft(DeltaTable.create(spark).location(path).addColumns(base.schema)) {
      case (b, (k, v)) => b.property(k, v)
    }
    (if (clusterBy.isEmpty) builder else builder.clusterBy(clusterBy: _*)).execute()
    base.write.format("delta").mode("append").save(path)
  }

  private def optimize(spark: SparkSession, path: String): Unit =
    DeltaTable.forPath(spark, path).optimize().executeCompaction()

  private def zOrderByUser(spark: SparkSession, path: String): Unit =
    DeltaTable.forPath(spark, path).optimize().executeZOrderBy("userId")

  private def purgeDeletionVectors(spark: SparkSession, path: String): Unit =
    spark.sql(s"REORG TABLE delta.`$path` APPLY (PURGE)")

  val all: Seq[Design] = Seq(
    new Design("plain", "Plain table", plainWrite),
    new Design(
      "partitioned",
      "Partitioned by date",
      (_, base, path) =>
        base
          .withColumn("eventDate", to_date(col("eventTime")))
          .write
          .format("delta")
          .partitionBy("eventDate")
          .mode("overwrite")
          .save(path)
    ),
    new Design(
      "zorder",
      "Z-order by userId",
      plainWrite,
      maintain = Some(zOrderByUser)
    ),
    new Design(
      "dv",
      "Deletion vectors",
      createThenAppend(deletionVectors, Nil)
    ),
    new Design(
      "dv-purge",
      "Deletion vectors + REORG PURGE",
      createThenAppend(deletionVectors, Nil),
      purge = Some(purgeDeletionVectors)
    ),
    new Design(
      "liquid",
      "Liquid clustering by userId",
      createThenAppend(Map.empty, Seq("userId")),
      maintain = Some(optimize)
    ),
    new Design(
      "liquid-dv",
      "Liquid clustering + deletion vectors",
      createThenAppend(deletionVectors, Seq("userId")),
      maintain = Some(optimize)
    )
  )

  val ids: Seq[String] = all.map(_.id)
}
