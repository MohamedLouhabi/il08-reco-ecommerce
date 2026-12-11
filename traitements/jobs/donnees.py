# -*- coding: utf-8 -*-
"""Chargement des interactions pour les traitements Spark (partie Étudiant 3).

Source des données (variable SOURCE_INTERACTIONS ou option --source) :
  - auto    : table Silver si elle existe, sinon lecture directe du topic Kafka (défaut) ;
  - silver  : table Hudi s3a://silver/interactions (partie 2) ;
  - kafka   : lecture « batch » de tout le topic « interactions » (du début à la fin) ;
  - fichier:<chemin> : fichier(s) JSON lignes au format du topic (tests, démonstration hors ligne).

Quelle que soit la source, les données sont ramenées au même format propre par nettoyer() :
types corrects, événements valides uniquement, dédoublonnage sur event_id, score implicite.
"""
import logging

from pyspark.sql import functions as F

import commun

log = logging.getLogger("traitements.donnees")

COLONNES = [c.name for c in commun.SCHEMA_INTERACTION.fields]
COLONNES_OBLIGATOIRES = ("event_id", "source", "event_type", "user_id", "item_id", "event_time")


def lire_kafka(spark):
    """Lit tout le contenu actuel du topic (batch, pas de streaming) et décode le JSON."""
    brut = (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", commun.env("KAFKA_BOOTSTRAP", "kafka:29092"))
            .option("subscribe", commun.env("TOPIC_INTERACTIONS", "interactions"))
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load())
    return (brut.select(F.from_json(F.col("value").cast("string"), commun.SCHEMA_INTERACTION).alias("m"))
                .select("m.*"))


def lire_source(spark, source):
    """Retourne (DataFrame brut, nom de la source réellement utilisée)."""
    source = (source or commun.env("SOURCE_INTERACTIONS", "auto")).strip()
    if source == "auto":
        source = "silver" if commun.table_existe(spark, commun.SILVER_INTERACTIONS) else "kafka"
        if source == "kafka":
            log.warning("table Silver absente (%s) : lecture directe du topic Kafka", commun.SILVER_INTERACTIONS)
    if source == "silver":
        return commun.lire_hudi(spark, commun.SILVER_INTERACTIONS), source
    if source == "kafka":
        return lire_kafka(spark), source
    if source.startswith("fichier:"):
        return spark.read.schema(commun.SCHEMA_INTERACTION).json(source[len("fichier:"):]), source
    raise ValueError("source inconnue : %s (auto, silver, kafka ou fichier:<chemin>)" % source)


def _horodatage(col):
    """event_time peut être une chaîne ISO 8601 (Kafka, JSON) ou déjà un timestamp (Silver)."""
    return F.coalesce(F.col(col).cast("timestamp"),
                      F.to_timestamp(F.col(col).cast("string"), "yyyy-MM-dd'T'HH:mm:ssX"))


def nettoyer(df):
    """Format unique pour tous les traitements, quelle que soit la source."""
    manquantes = [c for c in COLONNES_OBLIGATOIRES if c not in df.columns]
    if manquantes:
        raise ValueError("colonnes absentes des interactions : %s" % manquantes)

    def col_ou_null(nom, type_):
        return (F.col(nom) if nom in df.columns else F.lit(None)).cast(type_).alias(nom)

    scores = F.create_map(*[x for t, s in commun.SCORES_IMPLICITES.items() for x in (F.lit(t), F.lit(s))])
    propre = (df.select(
                  F.col("event_id").cast("string").alias("event_id"),
                  F.col("source").cast("string").alias("source"),
                  F.lower(F.trim(F.col("event_type").cast("string"))).alias("event_type"),
                  F.col("user_id").cast("string").alias("user_id"),
                  F.col("item_id").cast("string").alias("item_id"),
                  _horodatage("event_time").alias("event_time"),
                  col_ou_null("order_id", "string"),
                  col_ou_null("quantity", "int"),
                  col_ou_null("price", "double"),
                  col_ou_null("country", "string"))
              .where(F.col("event_id").isNotNull() & F.col("user_id").isNotNull()
                     & F.col("item_id").isNotNull() & F.col("event_time").isNotNull()
                     & F.col("event_type").isin(*commun.TYPES_EVENEMENT))
              .dropDuplicates(["event_id"])
              .withColumn("quantity", F.when(F.col("quantity") > 0, F.col("quantity")).otherwise(F.lit(1)))
              .withColumn("score", scores[F.col("event_type")])
              .withColumn("jour", F.to_date("event_time")))
    return propre


def charger_interactions(spark, source=None):
    brut, utilisee = lire_source(spark, source)
    df = nettoyer(brut).cache()
    n = df.count()
    log.info("%d interactions chargées depuis « %s »", n, utilisee)
    if n == 0:
        raise RuntimeError("aucune interaction disponible (source « %s ») : lancer le producteur d'abord" % utilisee)
    return df
