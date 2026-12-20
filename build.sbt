scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "EarthquakeWatch",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "4.2.0",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
      "org.mongodb.spark" %% "mongo-spark-connector" % "11.2.0"
    )
  )