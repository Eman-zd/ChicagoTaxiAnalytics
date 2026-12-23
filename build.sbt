ThisBuild / scalaVersion := "2.13.16"

lazy val root = (project in file("."))
  .settings(
    name := "ChicagoTaxiAnalytics",

    version := "1.0.0",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "4.0.1",
      "org.apache.spark" %% "spark-sql" % "4.0.1",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.0.1",
      "org.mongodb.spark" %% "mongo-spark-connector" % "11.2.0",
      "org.apache.spark" %% "spark-mllib" % "4.0.1"
    )
  )