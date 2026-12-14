# Image Airflow (partie 4) : Airflow 2.10 + le Spark de la partie 2.
# Les tâches du DAG lancent les jobs PySpark avec SparkSubmitOperator (cours, chapitre 11).
# Spark et Java sont copiés depuis l'image lakehouse/ : même version de Spark et mêmes jars
# (Hudi, S3A pour MinIO, Kafka) que les jobs des parties 2 et 3, rien à télécharger au lancement.
FROM apache/airflow:2.10.5-python3.11

USER root
COPY --from=lakehouse /opt/java/openjdk /opt/java/openjdk
COPY --from=lakehouse /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:/opt/java/openjdk/bin:${PATH}"
# dossier où les jobs Spark déposent leurs rapports (lus ensuite par les tâches Python du DAG)
RUN mkdir -p /opt/airflow/rapports && chown airflow: /opt/airflow/rapports

USER airflow
# fournisseur Spark d'Airflow (SparkSubmitOperator) + numpy, indispensable à pyspark.ml (ALS, FPGrowth)
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
      "apache-airflow-providers-apache-spark" "numpy" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
