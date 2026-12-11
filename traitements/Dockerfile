# Image des traitements Spark (partie Étudiant 3).
# Base : image Spark + Hudi + S3A + Kafka de la partie 2 (lakehouse/), sans la modifier.
# On ajoute seulement numpy, indispensable à pyspark.ml (ALS, FPGrowth, évaluateurs).
FROM lakehouse

USER root
RUN python3 -m pip install --no-cache-dir "numpy==1.26.4"
COPY --chown=spark:spark jobs /opt/lakehouse/traitements/jobs
COPY --chown=spark:spark tests /opt/lakehouse/traitements/tests
ENV PYTHONPATH=/opt/lakehouse/jobs:/opt/lakehouse/traitements/jobs:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
USER spark

ENTRYPOINT ["/bin/sh", "-c", "exec spark-submit --master local[*] --driver-memory ${SPARK_DRIVER_MEMORY:-3g} /opt/lakehouse/traitements/jobs/lancer_traitements.py \"$@\"", "--"]
CMD ["tout"]
