// SahlPay GraphX job. Versions must match the cluster image (see README "Version matrix").
name := "sahlpay-graphx"
version := "1.0.0"
scalaVersion := "2.12.18"           // Spark 3.5.x pre-built distributions use Scala 2.12 (here 2.12.18)

val sparkVersion = "3.5.3"

libraryDependencies ++= Seq(
  // "provided": the cluster already ships Spark SQL, GraphX and the s3a jars
  "org.apache.spark" %% "spark-sql"    % sparkVersion % "provided",
  "org.apache.spark" %% "spark-graphx" % sparkVersion % "provided"
)

// `sbt package` produces target/scala-2.12/sahlpay-graphx_2.12-1.0.0.jar (thin jar, no assembly plugin needed)
Compile / scalacOptions ++= Seq("-deprecation", "-feature")
