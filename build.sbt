ThisBuild / scalaVersion := "2.13.16"
ThisBuild / version := "0.1.0"

lazy val commonSettings = Seq(
  libraryDependencies += "org.scalameta" %% "munit" % "1.0.4" % Test,
  Compile / run / fork := true,
  Test / fork := true
)

lazy val akka = (project in file(".")).settings(commonSettings).settings(
  name := "energy-telemetry-akka",
  libraryDependencies ++= Seq(
    "com.typesafe.akka" %% "akka-stream" % "2.6.20",
    "com.typesafe.akka" %% "akka-stream-testkit" % "2.6.20" % Test
  )
)

// Pekko provides the same stream operators under its own package namespace.
// Compile the same graph and demand tests against each real runtime separately.
def pekkoSources(sourceRoot: File, destination: File): Seq[File] =
  (sourceRoot ** "*.scala").get.map { source =>
    val relative = IO.relativize(sourceRoot, source).get
    val target = destination / relative
    val adapted = IO.read(source).replace("akka.", "org.apache.pekko.")
    IO.createDirectory(target.getParentFile)
    IO.write(target, adapted)
    target
  }

lazy val pekko = (project in file("backends/pekko")).settings(commonSettings).settings(
  name := "energy-telemetry-pekko",
  libraryDependencies ++= Seq(
    "org.apache.pekko" %% "pekko-stream" % "1.1.5",
    "org.apache.pekko" %% "pekko-stream-testkit" % "1.1.5" % Test
  ),
  Compile / sourceGenerators += Def.task {
    pekkoSources((akka / Compile / scalaSource).value, (Compile / sourceManaged).value)
  }.taskValue,
  Test / sourceGenerators += Def.task {
    pekkoSources((akka / Test / scalaSource).value, (Test / sourceManaged).value)
  }.taskValue
)
