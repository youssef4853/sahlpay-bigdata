"""Part 1 - connect to the standalone cluster and print the required session facts."""
from utils.storage import get_spark, print_cluster_info
from utils.evidence import save_result

if __name__ == "__main__":
    spark = get_spark("SahlPay-Part1-ClusterCheck")
    print_cluster_info(spark)
    sc = spark.sparkContext
    # tiny distributed job to prove executors actually run tasks
    n = sc.parallelize(range(1_000_000), 8).map(lambda x: x % 7).sum()
    print("sanity job result    :", n)
    save_result("part1_cluster", {"spark_version": spark.version, "master": sc.master, "app_name": sc.appName,
                                  "default_parallelism": sc.defaultParallelism, "ui": sc.uiWebUrl})
    spark.stop()
