ThisBuild / scalaVersion := "2.13.18"
ThisBuild / organization := "com.lunatech"

val sparkVersion = "4.3.0"
val deltaVersion = "4.5.0"

// Spark runs on the Java module system; these opens are what spark-submit adds for you.
// We start the JVM ourselves (sbt run, tests, the Docker image), so we add them here.
val sparkJavaOptions = Seq(
  "-XX:+IgnoreUnrecognizedVMOptions",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false",
  "-Dio.netty.tryReflectionSetAccessible=true"
)

lazy val root = project
  .in(file("."))
  .enablePlugins(JavaAppPackaging)
  .settings(
    name := "delta-deletion",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "io.delta" %% "delta-spark" % deltaVersion,
      "org.scalameta" %% "munit" % "1.3.6" % Test
    ),
    Compile / mainClass := Some("com.lunatech.deltadeletion.Main"),
    run / fork := true,
    run / javaOptions ++= sparkJavaOptions :+ "-Xmx8g",
    Test / fork := true,
    Test / javaOptions ++= sparkJavaOptions :+ "-Xmx2g",
    // Goes into the start script of `sbt stage`, used by the Docker image.
    Universal / javaOptions ++= sparkJavaOptions.map("-J" + _)
  )
