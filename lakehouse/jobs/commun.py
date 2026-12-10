# -*- coding: utf-8 -*-
"""Éléments partagés par les jobs du Data Lake / Lakehouse (partie Étudiant 2).
 
- création de la session Spark configurée pour MinIO (S3A) et Apache Hudi ;
- chemins des zones Bronze / Silver / Gold ;
- schéma JSON des messages du topic « interactions » (contrat avec le producteur) ;
- fonctions d'écriture / lecture Hudi réutilisables par les autres jobs (Gold, ALS, FPGrowth...).
"""
import logging
import os
 
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, DoubleType, StringType, StructField, StructType
 
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logging.getLogger("py4j").setLevel(logging.WARNING)
 
 
def env(nom, defaut):
    return os.environ.get(nom, defaut)
 
 
# ------------------------------------------------------------------ zones du lac
BUCKET_BRONZE = env("BUCKET_BRONZE", "bronze")
BUCKET_SILVER = env("BUCKET_SILVER", "silver")
BUCKET_GOLD = env("BUCKET_GOLD", "gold")
 
# Bronze : messages Kafka bruts (Parquet, valeur JSON non modifiée)
BRONZE_INTERACTIONS = "s3a://%s/interactions" % BUCKET_BRONZE
BRONZE_REJETS = "s3a://%s/interactions_rejets" % BUCKET_BRONZE
# Silver : table Hudi des interactions nettoyées et dédoublonnées
SILVER_INTERACTIONS = "s3a://%s/interactions" % BUCKET_SILVER
SILVER_QUARANTAINE = "s3a://%s/_quarantaine/interactions" % BUCKET_SILVER
# Gold : tables Hudi prêtes pour l'analyse et le ML
GOLD = "s3a://%s" % BUCKET_GOLD
 
 
def chemin_gold(table):
    return "%s/%s" % (GOLD, table)
 
 
def checkpoint(nom):
    """Les checkpoints Structured Streaming sont eux aussi dans MinIO : un redémarrage reprend
    exactement là où le job s'était arrêté (pas de perte, pas de doublon côté Bronze)."""
    return "s3a://%s/_checkpoints/%s" % (BUCKET_BRONZE, nom)
 
 
# ------------------------------------------------------- contrat du topic « interactions »
# Même format que producteur/sources.py (Étudiant 1).
SCHEMA_INTERACTION = StructType([
    StructField("event_id", StringType()),
    StructField("source", StringType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("item_id", StringType()),
    StructField("event_time", StringType()),
    StructField("order_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", DoubleType()),
    StructField("country", StringType()),
    StructField("ingested_at", StringType()),
])
 
TYPES_EVENEMENT = ("view", "addtocart", "purchase")
# Poids du feedback implicite (utilisé plus tard par ALS) : un achat compte plus qu'une vue.
SCORES_IMPLICITES = {"view": 1.0, "addtocart": 3.0, "purchase": 5.0}
 
 
# -------------------------------------------------------------------- session Spark
def session(nom_app):
    """Session Spark avec S3A (MinIO) et les extensions Hudi.
 
    Les jars (hudi-spark3.5-bundle, hadoop-aws, spark-sql-kafka) sont copiés dans l'image
    (voir lakehouse/Dockerfile), il n'y a donc rien à télécharger au démarrage."""
    b = (SparkSession.builder.appName(nom_app)
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "4"))
         # --- MinIO via le connecteur S3A
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.hadoop.fs.s3a.endpoint", env("S3_ENDPOINT", "http://minio:9000"))
         .config("spark.hadoop.fs.s3a.access.key", env("MINIO_ROOT_USER", "minioadmin"))
         .config("spark.hadoop.fs.s3a.secret.key", env("MINIO_ROOT_PASSWORD", "minioadmin"))
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                 "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))
    return spark
 
 
# ------------------------------------------------------------------------ Hudi
COMMITS_CONSERVES = int(env("HUDI_COMMITS_CONSERVES", "20"))
 
def options_hudi(table, cle, precombine, partition=None, operation="upsert", type_table="COPY_ON_WRITE"):
    """Options d'écriture Hudi communes à toutes les tables du projet.
 
    table      : nom logique de la table Hudi
    cle        : colonne clé d'enregistrement (clé d'upsert)
    precombine : colonne qui départage deux versions d'un même enregistrement (la plus grande gagne)
    partition  : colonne de partitionnement (None = table non partitionnée)
    """
    o = {
        "hoodie.table.name": table,
        "hoodie.datasource.write.table.type": type_table,
        "hoodie.datasource.write.operation": operation,
        "hoodie.datasource.write.recordkey.field": cle,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        # versions de fichiers gardées par le cleaner : on peut revenir sur les N derniers commits
        # (time travel, requêtes incrémentales). L'archivage de la timeline doit garder davantage.
        "hoodie.clean.commits.retained": str(COMMITS_CONSERVES),
        "hoodie.keep.min.commits": str(COMMITS_CONSERVES + 10),
        "hoodie.keep.max.commits": str(COMMITS_CONSERVES + 20),
        "hoodie.upsert.shuffle.parallelism": "4",
        "hoodie.insert.shuffle.parallelism": "4",
        "hoodie.bulkinsert.shuffle.parallelism": "4",
    }
    if partition:
        o["hoodie.datasource.write.partitionpath.field"] = partition
        o["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.SimpleKeyGenerator"
    else:
        o["hoodie.datasource.write.partitionpath.field"] = ""
        o["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
        # l'index de statistiques par partition n'a pas de sens sans partition
        o["hoodie.metadata.index.partition.stats.enable"] = "false"
    return o
 
 
def ecrire_hudi(df, chemin, table, cle, precombine, partition=None, operation="upsert"):
    """Écrit (upsert par défaut) un DataFrame dans une table Hudi.
 
    Exemple pour l'Étudiant 3 :
        ecrire_hudi(recos, chemin_gold("recommandations_client"), "recommandations_client",
                    cle="user_id", precombine="genere_le")
    """
    (df.write.format("hudi")
       .options(**options_hudi(table, cle, precombine, partition, operation))
       .mode("append")
       .save(chemin))
 
 
def lire_hudi(spark, chemin):
    """Lecture « snapshot » (dernier état) d'une table Hudi."""
    return spark.read.format("hudi").load(chemin)
 
 
def chemin_existe(spark, chemin):
    p = spark._jvm.org.apache.hadoop.fs.Path(chemin)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)
 
 
def table_existe(spark, chemin):
    return chemin_existe(spark, chemin + "/.hoodie")
 