# Image Spark commune aux jobs du Data Lake / Lakehouse (partie Étudiant 2).
# Spark 3.5 + Java 11 + Python 3, avec les jars nécessaires copiés à la construction :
#   - connecteur Kafka pour Structured Streaming
#   - hadoop-aws (S3A) pour lire / écrire dans MinIO
#   - bundle Apache Hudi pour Spark 3.5
FROM apache/spark:3.5.10-scala2.12-java11-python3-ubuntu
 
ARG SPARK_VERSION=3.5.10
ARG HUDI_VERSION=1.0.2
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG MAVEN=https://repo1.maven.org/maven2
 
USER root
RUN set -eux; cd /opt/spark/jars; \
    for jar in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar \
      com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar \
      org/apache/hudi/hudi-spark3.5-bundle_2.12/${HUDI_VERSION}/hudi-spark3.5-bundle_2.12-${HUDI_VERSION}.jar \
    ; do curl -fsSL --retry 5 --retry-delay 10 --retry-all-errors -O "${MAVEN}/${jar}"; done; \
    pip3 install --no-cache-dir pytest==8.3.4; \
    mkdir -p /opt/lakehouse && chown -R spark:spark /opt/lakehouse
 
WORKDIR /opt/lakehouse
COPY conf/log4j2.properties conf/spark-defaults.conf /opt/spark/conf/
COPY --chown=spark:spark jobs ./jobs
COPY --chown=spark:spark tests ./tests
ENV PYTHONPATH=/opt/lakehouse/jobs:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PATH="/opt/spark/bin:${PATH}"
USER spark
 
# commande par défaut : surchargée par chaque service du docker-compose.yml
CMD ["spark-submit", "--master", "local[2]", "jobs/verifier_installation.py"]
 