import sbt.CrossVersion
import zio.sbt.WebsitePlugin.autoImport._

// The benchmark modules aren't in root's aggregate, so they're named here.
addCommandAlias(
  "lint",
  "; scalafmtSbtCheck; scalafmtCheckAll; headerCheckAll" +
    "; benchmarks/scalafmtCheckAll; benchmarks/headerCheckAll" +
    "; benchmarksSeries2/scalafmtCheckAll; benchmarksSeries2/headerCheckAll"
)
addCommandAlias(
  "fmt",
  "; scalafmtSbt; scalafmtAll; headerCreateAll" +
    "; benchmarks/scalafmtAll; benchmarks/headerCreateAll" +
    "; benchmarksSeries2/scalafmtAll; benchmarksSeries2/headerCreateAll"
)
addCommandAlias("cov", "; coverage; test; coverageAggregate")

val zioVersion        = "2.1.28"
val zioPreludeVersion = "1.0.0-RC49"
// A snapshot with zio/zio-blocks#2033 (optic literal comparisons use the field's own schema) and #2107 (zio-prelude
// newtypes get an opaque TypeId, so their record registers match Reflect.Record.registers), resolved from Central
// Snapshots below. Temporary: RC1 must use the first zio-blocks release that includes them, since a release on Maven
// Central can't depend on a snapshot.
val zioBlocksVersion  = "0.0.58+28-4062b307-SNAPSHOT"
val awsSdkVersion     = "2.61.8"
val catsEffectVersion = "3.7.2"
val fs2Version        = "3.16.0"
val scala213Version   = "2.13.18"
val scala3Version     = "3.9.0" // Scala 3.9 LTS

// sbt-dynver derives the version from the nearest `v` tag. Before the first 3.x tag it gives `0.0.0+<commits>-<sha>`,
// which sorts below the 1.0.0-RC releases, so that prefix becomes `3.0.0-M0`: each snapshot gets its own version
// (`3.0.0-M0+150-d7699cd9-SNAPSHOT`) that sorts after 1.0.0-RC27 and before 3.0.0-M1. A tag makes this a no-op.
ThisBuild / version ~= (v => if (v.startsWith("0.0.0+")) "3.0.0-M0" + v.stripPrefix("0.0.0") else v)
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / resolvers += "Central Snapshots" at "https://central.sonatype.com/repository/maven-snapshots/"
ThisBuild / organization  := "dev.zio"
// Scala 3 LTS is the primary/default version; later Scala 3 compilers read its artifacts. 2.13 is the
// secondary cross-build target. `benchmarks` is Scala 3 only: it isn't in root's aggregate, so `+` /
// `++2.13.18` commands don't build it.
ThisBuild / scalaVersion  := scala3Version
ThisBuild / homepage      := Some(url("https://github.com/zio/zio-dynamodb"))
ThisBuild / licenses      := List("Apache-2.0" -> url("http://www.apache.org/licenses/LICENSE-2.0"))
ThisBuild / developers    := List(
  Developer("jdegoes", "John De Goes", "john@degoes.net", url("http://degoes.net"))
)
ThisBuild / scmInfo       := Some(
  ScmInfo(
    url("https://github.com/zio/zio-dynamodb"),
    "scm:git:git@github.com:zio/zio-dynamodb.git"
  )
)
ThisBuild / headerLicense := Some(HeaderLicense.ALv2("2021-2026", "John A. De Goes and the ZIO Contributors"))
// Silences Scala 3 syntax deprecations whose replacements (`?`, `xs*`, `(using ...)`) don't compile on
// 2.13, so shared sources keep the 2.13 forms.
ThisBuild / scalacOptions ++= {
  CrossVersion.partialVersion(scalaVersion.value) match {
    case Some((3, _)) =>
      Seq(
        "-Wconf:msg=`_` is deprecated for wildcard arguments:s",
        "-Wconf:msg=Ignoring .*this.* qualifier:s",
        "-Wconf:msg=Implicit parameters should be provided with a `using` clause:s",
        "-Wconf:msg=The syntax `.*` is no longer supported for vararg splices:s",
        "-Wconf:msg=The trailing ` _` for eta-expansion is unnecessary:s"
      )
    case _            => Seq.empty
  }
}

lazy val core = (project in file("core"))
  .settings(
    name                  := "zio-dynamodb-core",
    crossScalaVersions    := Seq(scala3Version, scala213Version),
    // GeneratedAttrMapApplies/GeneratedFromAttributeValueAs are mechanically
    // generated 22-arity overload sets (see CLAUDE.md) — each overload is
    // structurally identical to ones already exercised, so per-arity coverage
    // adds no risk-reduction, only inflated line counts. Excluded from coverage
    // measurement rather than tested arity-by-arity.
    coverageExcludedFiles := ".*GeneratedAttrMapApplies.*;.*GeneratedFromAttributeValueAs.*",
    Compile / unmanagedSourceDirectories ++= {
      val base = (Compile / sourceDirectory).value
      CrossVersion.partialVersion(scalaVersion.value) match {
        case Some((3, _)) => Seq(base / "scala-3")
        case Some((2, _)) => Seq(base / "scala-2")
        case _            => Seq.empty
      }
    },
    Test / unmanagedSourceDirectories ++= {
      val base = (Test / sourceDirectory).value
      CrossVersion.partialVersion(scalaVersion.value) match {
        case Some((3, _)) => Seq(base / "scala-3")
        case Some((2, _)) => Seq(base / "scala-2")
        case _            => Seq.empty
      }
    },
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio-blocks-chunk" % zioBlocksVersion,
      "dev.zio" %% "zio-test"         % zioVersion % Test,
      "dev.zio" %% "zio-test-sbt"     % zioVersion % Test
    ),
    testFrameworks        := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val aws = (project in file("aws"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(
    name               := "zio-dynamodb-aws",
    crossScalaVersions := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "software.amazon.awssdk" % "dynamodb"         % awsSdkVersion,
      "software.amazon.awssdk" % "netty-nio-client" % awsSdkVersion % Test,
      "dev.zio"               %% "zio-test"         % zioVersion    % Test,
      "dev.zio"               %% "zio-test-sbt"     % zioVersion    % Test
    ),
    testFrameworks     := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val blocksSchema = (project in file("blocks-schema"))
  .dependsOn(core)
  .settings(
    name               := "zio-dynamodb-blocks-schema",
    crossScalaVersions := Seq(scala3Version, scala213Version),
    Compile / unmanagedSourceDirectories ++= {
      val base = (Compile / sourceDirectory).value
      CrossVersion.partialVersion(scalaVersion.value) match {
        case Some((3, _)) => Seq(base / "scala-3")
        case Some((2, _)) => Seq(base / "scala-2")
        case _            => Seq.empty
      }
    },
    Test / unmanagedSourceDirectories ++= {
      val base = (Test / sourceDirectory).value
      CrossVersion.partialVersion(scalaVersion.value) match {
        case Some((3, _)) => Seq(base / "scala-3")
        case Some((2, _)) => Seq(base / "scala-2")
        case _            => Seq.empty
      }
    },
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio-blocks-chunk"  % zioBlocksVersion,
      "dev.zio" %% "zio-blocks-schema" % zioBlocksVersion,
      "dev.zio" %% "zio-test"          % zioVersion % Test,
      "dev.zio" %% "zio-test-sbt"      % zioVersion % Test
    ),
    testFrameworks     := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val zioInterpreter = (project in file("zio"))
  .dependsOn(aws)
  .settings(
    name               := "zio-dynamodb-zio",
    crossScalaVersions := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio"          % zioVersion,
      "dev.zio" %% "zio-streams"  % zioVersion % Test,
      "dev.zio" %% "zio-test"     % zioVersion % Test,
      "dev.zio" %% "zio-test-sbt" % zioVersion % Test
    ),
    testFrameworks     := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val blocksSchemaDdbExpr = (project in file("blocks-schema-ddbexpr"))
  .dependsOn(blocksSchema, core % "test->test")
  .settings(
    name               := "zio-dynamodb-blocks-schema-ddbexpr",
    crossScalaVersions := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio-test"     % zioVersion        % Test,
      "dev.zio" %% "zio-test-sbt" % zioVersion        % Test,
      "dev.zio" %% "zio-prelude"  % zioPreludeVersion % Test
    ),
    testFrameworks     := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val futureInterpreter = (project in file("future"))
  .dependsOn(aws)
  .settings(
    name               := "zio-dynamodb-future",
    crossScalaVersions := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio-test"     % zioVersion % Test,
      "dev.zio" %% "zio-test-sbt" % zioVersion % Test
    ),
    testFrameworks     := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val directInterpreter = (project in file("direct"))
  .dependsOn(aws)
  .settings(
    name               := "zio-dynamodb-direct",
    crossScalaVersions := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio-test"     % zioVersion % Test,
      "dev.zio" %% "zio-test-sbt" % zioVersion % Test
    ),
    testFrameworks     := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val ceInterpreter = (project in file("ce"))
  .dependsOn(aws, blocksSchemaDdbExpr % Test)
  .settings(
    name               := "zio-dynamodb-ce",
    crossScalaVersions := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "org.typelevel"         %% "cats-effect"       % catsEffectVersion,
      "org.typelevel"         %% "munit-cats-effect" % "2.2.1"       % Test,
      "org.testcontainers"     % "testcontainers"    % "2.0.5"       % Test,
      "software.amazon.awssdk" % "netty-nio-client"  % awsSdkVersion % Test,
      "org.slf4j"              % "slf4j-nop"         % "2.0.20"      % Test
    ),
    testFrameworks     := Seq(new TestFramework("munit.Framework"))
  )

lazy val it = (project in file("it"))
  .dependsOn(zioInterpreter, ceInterpreter, futureInterpreter, directInterpreter, blocksSchema, blocksSchemaDdbExpr)
  .settings(
    name                     := "zio-dynamodb-it",
    publish / skip           := true,
    coverageEnabled          := false,
    crossScalaVersions       := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "dev.zio"               %% "zio-test"         % zioVersion,
      "dev.zio"               %% "zio-test-sbt"     % zioVersion,
      "org.testcontainers"     % "testcontainers"   % "2.0.5",
      "software.amazon.awssdk" % "netty-nio-client" % awsSdkVersion,
      "org.slf4j"              % "slf4j-nop"        % "2.0.20"
    ),
    testFrameworks           := Seq(new TestFramework("zio.test.sbt.ZTestFramework")),
    Test / parallelExecution := false
  )

lazy val benchmarks = (project in file("benchmarks"))
  .dependsOn(
    aws,
    blocksSchema,
    ceInterpreter,
    futureInterpreter,
    directInterpreter,
    blocksSchemaDdbExpr,
    core % "compile->test"
  )
  .enablePlugins(JmhPlugin)
  .settings(
    name            := "zio-dynamodb-benchmarks",
    publish / skip  := true,
    fork            := true,
    coverageEnabled := false,
    libraryDependencies ++= Seq(
      "org.systemfw"  %% "dynosaur-core" % "0.7.1",
      "org.scanamo"   %% "scanamo"       % "7.0.0",
      "org.typelevel" %% "cats-effect"   % catsEffectVersion
    )
  )

// zio-dynamodb 2.x defines the same `zio.dynamodb` classes as 3.x (e.g. `AttributeValue`), so its
// codec benchmark lives here, with no `dependsOn` on any 3.x module and so no shared classpath.
lazy val benchmarksSeries2 = (project in file("benchmarks-series-2"))
  .enablePlugins(JmhPlugin)
  .settings(
    name                             := "zio-dynamodb-benchmarks-series-2",
    publish / skip                   := true,
    fork                             := true,
    coverageEnabled                  := false,
    libraryDependencies += "dev.zio" %% "zio-dynamodb" % "1.0.0-RC27"
  )

lazy val examples = (project in file("examples"))
  .dependsOn(
    zioInterpreter,
    ceInterpreter,
    futureInterpreter,
    directInterpreter,
    blocksSchema,
    blocksSchemaDdbExpr,
    core % "test->test"
  )
  .settings(
    name               := "zio-dynamodb-examples",
    publish / skip     := true,
    coverageEnabled    := false,
    crossScalaVersions := Seq(scala3Version, scala213Version),
    libraryDependencies ++= Seq(
      "dev.zio" %% "zio-streams"  % zioVersion,
      "co.fs2"  %% "fs2-core"     % fs2Version, // Cats Effect streaming example
      "dev.zio" %% "zio-prelude"  % zioPreludeVersion, // Newtype/Subtype wrapped-scalar examples
      "dev.zio" %% "zio-test"     % zioVersion % Test,
      "dev.zio" %% "zio-test-sbt" % zioVersion % Test
    ),
    testFrameworks     := Seq(new TestFramework("zio.test.sbt.ZTestFramework"))
  )

lazy val docs = project
  .in(file("zio-dynamodb-docs"))
  .settings(
    name                                       := "zio-dynamodb-docs",
    moduleName                                 := "zio-dynamodb-docs",
    // The 2.x branch's content lives at top-level docs/, not the project's own
    // basedir (zio-dynamodb-docs/src/main/mdoc) — mirrored explicitly here rather
    // than relying on mdoc's implicit default, which doesn't match that layout.
    mdocIn                                     := (ThisBuild / baseDirectory).value / "docs",
    projectName                                := "ZIO DynamoDB",
    mainModuleName                             := (core / moduleName).value,
    projectStage                               := ProjectStage.Experimental,
    ScalaUnidoc / unidoc / unidocProjectFilter := inProjects(
      core,
      aws,
      blocksSchema,
      zioInterpreter,
      blocksSchemaDdbExpr,
      futureInterpreter,
      directInterpreter,
      ceInterpreter
    ),
    libraryDependencies += "dev.zio"           %% "zio-streams" % zioVersion, // pagination recipe
    publish / skip                             := true
  )
  .dependsOn(
    core,
    aws,
    blocksSchema,
    zioInterpreter,
    blocksSchemaDdbExpr,
    futureInterpreter,
    directInterpreter,
    ceInterpreter
  )
  .enablePlugins(WebsitePlugin)

// `docs` is left out: it builds with Scala 3 only, and after `++2.13.18` its dependencies are 2.13 while it isn't, so
// its `update` fails on mixed `_2.13` / `_3` artifacts. CI runs its tasks by name (`docs/buildWebsite`).
lazy val root = (project in file("."))
  .aggregate(
    core,
    aws,
    blocksSchema,
    zioInterpreter,
    blocksSchemaDdbExpr,
    futureInterpreter,
    directInterpreter,
    ceInterpreter,
    it,
    examples
  )
  .enablePlugins(zio.sbt.ZioSbtCiPlugin)
  .settings(
    name           := "zio-dynamodb",
    publish / skip := true
  )

// ciGenerateGithubWorkflow reads these at ThisBuild scope, not project scope — setting
// them inside root's .settings(...) silently has no effect on the generated workflow.
ThisBuild / ciEnabledBranches           := Seq("series/3.x")
ThisBuild / ciPublishSnapshots          := false // superseded by CiWorkflow.release's series/3.x-aware condition
ThisBuild / ciReleaseJobs               := Seq(CiWorkflow.release.value)
ThisBuild / ciBuildJobs += CiWorkflow.benchmarks.value
// No README PR, docs publishing or zio.dev notification from 3.x releases yet: the repository's default branch is
// still series/2.x, which those jobs would update. They return when 3.x becomes the default branch.
ThisBuild / ciUpdateReadmeJobs          := Seq.empty
ThisBuild / ciPostReleaseJobs           := Seq.empty
// Release drafting and dependency bots stay as they are on the repository today, which these would replace.
ThisBuild / ciEnableReleaseDrafter      := false
ThisBuild / ciEnableScalaSteward        := false
ThisBuild / ciEnableDependabot          := false
ThisBuild / ciEnableRegenerateWorkflows := false
// Read only inside ciGenerateGithubWorkflow, which sbt's unused-key lint can't see.
Global / excludeLintKeys ++= Set(
  ciEnableReleaseDrafter,
  ciEnableScalaSteward,
  ciEnableDependabot,
  ciEnableRegenerateWorkflows
)
