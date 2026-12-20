#!/bin/bash
# HEAD-check every jar URL used by docker/spark/Dockerfile before building (run on a machine with Internet access).
M=https://repo1.maven.org/maven2
for u in \
 $M/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 $M/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
 $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
 $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
 $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
 $M/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
 $M/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
 https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar ; do
  code=$(curl -s -o /dev/null -w "%{http_code}" -I -L "$u"); echo "$code  $u"
done
