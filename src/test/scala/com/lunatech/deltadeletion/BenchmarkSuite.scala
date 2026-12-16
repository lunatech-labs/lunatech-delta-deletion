package com.lunatech.deltadeletion

import java.nio.file.{Files, Path}
import scala.concurrent.duration._

/** Runs the whole pipeline on a tiny table and checks the claims the report makes. */
class BenchmarkSuite extends munit.FunSuite {

  override val munitTimeout: Duration = 10.minutes

  private val tmp: Path = Files.createTempDirectory("delta-deletion-test")

  private lazy val results: Map[String, Result] = {
    val settings = Settings
      .parse(Seq("scale=tiny", "rows=5000", "users=100", "runs=2", "batches=1,5", s"dataDir=$tmp/data", s"resultsDir=$tmp/results"))
      .fold(e => fail(e), identity)
    Main.run(settings).map(r => r.design -> r).toMap
  }

  test("every design runs and DELETE removes every erased row") {
    assertEquals(results.keySet, Designs.ids.toSet)
    results.values.foreach { r =>
      assertEquals(r.batches.map(_.users), Seq(1, 5), r.design)
      r.batches.foreach(b => assert(b.rows > 0 && b.filesTouched > 0, s"${r.design}: nothing deleted"))
      assertEquals(r.erasure.rowsLeft, 0L, r.design)
    }
  }

  test("time travel returns erased rows after DELETE, for every design") {
    results.values.foreach { r =>
      assertEquals(Some(r.erasure.recoverableAfterDelete), r.batches.find(_.users == 5).map(_.rows), r.design)
    }
  }

  test("VACUUM removes erased rows, except with deletion vectors and no purge") {
    val stillThere = results.values.filter(_.erasure.recoverableAfterVacuum > 0).map(_.design).toSet
    assertEquals(stillThere, Set("dv", "liquid-dv"))
  }

  test("report files are written") {
    assert(Files.exists(tmp.resolve("results/report.md")))
    assert(Files.exists(tmp.resolve("results/results.csv")))
  }

  test("settings reject unknown keys and designs") {
    assert(Settings.parse(Seq("rowz=1")).isLeft)
    assert(Settings.parse(Seq("designs=plain,nope")).isLeft)
    assert(Settings.parse(Seq("scale=huge")).isLeft)
    assert(Settings.parse(Seq("keepUi=yes")).isLeft)
    assertEquals(Settings.parse(Seq("scale=full")).map(_.rows), Right(20000000L))
  }

  test("lookups never hit an erased user, at every scale") {
    Seq("tiny", "small", "full").foreach { scale =>
      val s = Settings.parse(Seq(s"scale=$scale")).fold(e => fail(e), identity)
      val erased = s.erasedUserIds(s.mainBatch)
      assertEquals(erased.distinct.size, s.mainBatch, scale)
      assert(s.lookupUserIds.intersect(erased).isEmpty, scale)
    }
  }
}
