# One image for Spark master, workers, spark-submit driver and Jupyter, so every JVM/Python version is identical.
# Version matrix (see README):  Spark 3.5.3 | Scala 2.12 | Java 17 | Python 3.10 (Ubuntu 22.04)
#   hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262  (must match the Hadoop 3.3.4 bundled in Spark 3.5.3)
#   spark-sql-kafka-0-10 3.5.3 + kafka-clients 3.4.1 + commons-pool2 2.11.1
#   delta-spark 3.2.1 (Spark 3.5.x line) | GraphFrames 0.8.3-spark3.5-s_2.12
ARG SPARK_IMAGE=apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}
USER root
ARG SPARK_VERSION=3.5.3
ARG HADOOP_AWS=3.3.4
ARG AWS_SDK=1.12.262
ARG KAFKA_CLIENTS=3.4.1
ARG COMMONS_POOL=2.11.1
ARG DELTA=3.2.1
ARG GRAPHFRAMES=0.8.3-spark3.5-s_2.12
ENV MAVEN=https://repo1.maven.org/maven2

RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
RUN set -eux; cd /opt/spark/jars; \
    for u in \
      $MAVEN/org/apache/hadoop/hadoop-aws/${HADOOP_AWS}/hadoop-aws-${HADOOP_AWS}.jar \
      $MAVEN/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK}/aws-java-sdk-bundle-${AWS_SDK}.jar \
      $MAVEN/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      $MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      $MAVEN/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS}/kafka-clients-${KAFKA_CLIENTS}.jar \
      $MAVEN/org/apache/commons/commons-pool2/${COMMONS_POOL}/commons-pool2-${COMMONS_POOL}.jar \
      $MAVEN/io/delta/delta-spark_2.12/${DELTA}/delta-spark_2.12-${DELTA}.jar \
      $MAVEN/io/delta/delta-storage/${DELTA}/delta-storage-${DELTA}.jar ; \
    do curl -fsSLO "$u"; done; \
    curl -fsSL -o graphframes-${GRAPHFRAMES}.jar https://repos.spark-packages.org/graphframes/graphframes/${GRAPHFRAMES}/graphframes-${GRAPHFRAMES}.jar

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# GraphFrames' Python package is shipped inside its JAR: put the JAR on PYTHONPATH
ENV PYTHONPATH=/opt/sahlpay/spark:/opt/sahlpay/graphframes:/opt/spark/jars/graphframes-${GRAPHFRAMES}.jar
ENV SPARK_HOME=/opt/spark PATH=/opt/spark/bin:$PATH PYSPARK_PYTHON=python3

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh && mkdir -p /opt/sahlpay/results /opt/spark/work && chmod -R 777 /opt/spark/work /opt/sahlpay/results
WORKDIR /opt/sahlpay
ENTRYPOINT ["/entrypoint.sh"]
