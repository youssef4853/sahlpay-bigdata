import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * SahlPay - Part 6 (GraphX / Scala / RDD API).
 *
 * Input  : Parquet exported by graph_builder.py  <lake>/gold/graph/{vertices,edges}
 * Graph  : transfer graph = wallet vertices + TRANSFERS_TO edges (src -> dst)
 * Output : <lake>/gold/graph_metrics/graphx_{degrees,components,pagerank,timings} (Parquet)
 *
 * Args   : <lakeRoot e.g. s3a://lake or /tmp/lake> [pageRankTolerance=0.0001]
 */
object SahlPayGraphX {

  /** wall-clock seconds of a block (the block must trigger an action, GraphX is lazy) */
  def timed[T](block: => T): (T, Double) = {
    val t0 = System.nanoTime(); val r = block; (r, (System.nanoTime() - t0) / 1e9)
  }

  def main(args: Array[String]): Unit = {
    val lake = args.headOption.getOrElse("s3a://lake").stripSuffix("/")
    val tol  = if (args.length > 1) args(1).toDouble else 0.0001
    val spark = SparkSession.builder().appName("SahlPay-Part6-GraphX").getOrCreate()
    import spark.implicits._
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    val vDf: DataFrame = spark.read.parquet(s"$lake/gold/graph/vertices")
    val eDf: DataFrame = spark.read.parquet(s"$lake/gold/graph/edges")
      .filter($"relationship" === "TRANSFERS_TO")

    // 1. Unique numeric VertexId (Long). Sorting the string ids first makes the mapping deterministic/reproducible.
    val ids = vDf.filter($"type" === "wallet").select($"id").distinct().orderBy($"id").rdd
      .map(_.getString(0)).zipWithIndex()                       // RDD[(String, Long)]
    val idMap = ids.toDF("id", "vid").cache()
    println(s"wallet vertices mapped to Long ids: ${idMap.count()}")

    // 2. vertices RDD[(VertexId, String)] and edges RDD[Edge[(Long, Double)]]  (attr = (transaction_count, total_amount))
    val verticesRDD: RDD[(VertexId, String)] = ids.map { case (id, vid) => (vid, id) }
    val edgesRDD: RDD[Edge[(Long, Double)]] = eDf
      .join(idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "srcId"), "src")   // orphan edges (src not a vertex) vanish here
      .join(idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dstId"), "dst")
      .select($"srcId", $"dstId", $"transaction_count", $"total_amount").rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), (r.getLong(2), r.getDouble(3))))

    val graph: Graph[String, (Long, Double)] = Graph(verticesRDD, edgesRDD, "UNKNOWN").cache()
    println(s"GraphX graph: ${graph.vertices.count()} vertices, ${graph.edges.count()} edges")

    // 3. Algorithms (each timed on a materialising action)
    val ((deg, inDeg, outDeg), tDeg) = timed {
      val d = graph.degrees.cache(); val i = graph.inDegrees.cache(); val o = graph.outDegrees.cache()
      d.count(); i.count(); o.count(); (d, i, o)
    }
    val (cc, tCC) = timed { val c = graph.connectedComponents().vertices.cache(); c.count(); c }
    val (pr, tPR) = timed { val p = graph.pageRank(tol).vertices.cache(); p.count(); p }
    println(f"timings (s): degrees=$tDeg%.3f connectedComponents=$tCC%.3f pageRank=$tPR%.3f")

    // 4. Results back to DataFrames keyed by the business id and written to the lake
    val degDf = deg.toDF("vid", "degree")
      .join(inDeg.toDF("vid", "in_degree"), Seq("vid"), "left").join(outDeg.toDF("vid", "out_degree"), Seq("vid"), "left")
      .na.fill(0).join(idMap, "vid").select($"id", $"degree", $"in_degree", $"out_degree")
    val ccDf = cc.toDF("vid", "component").join(idMap, "vid")
      .withColumn("component_size", count("*").over(org.apache.spark.sql.expressions.Window.partitionBy("component")))
      .select($"id", $"component", $"component_size")
    val prDf = pr.toDF("vid", "pagerank").join(idMap, "vid").select($"id", $"pagerank")

    degDf.write.mode("overwrite").parquet(s"$lake/gold/graph_metrics/graphx_degrees")
    ccDf.write.mode("overwrite").parquet(s"$lake/gold/graph_metrics/graphx_components")
    prDf.write.mode("overwrite").parquet(s"$lake/gold/graph_metrics/graphx_pagerank")
    Seq(("degrees", tDeg), ("connectedComponents", tCC), ("pageRank", tPR)).toDF("algorithm", "seconds")
      .write.mode("overwrite").parquet(s"$lake/gold/graph_metrics/graphx_timings")

    println("--- top 10 PageRank (structural importance, NOT a fraud score) ---")
    prDf.orderBy($"pagerank".desc).show(10, truncate = false)
    println("--- 5 largest connected components of the transfer graph ---")
    ccDf.select("component", "component_size").distinct().orderBy($"component_size".desc).show(5, truncate = false)
    spark.stop()
  }
}
