# -*- coding: utf-8 -*-
"""Consommateur Spark Structured Streaming : topics Kafka -> zone Bronze (MinIO).
 
La zone Bronze garde les messages tels qu'ils arrivent : la valeur JSON n'est ni parsée ni
modifiée. On ajoute seulement les métadonnées Kafka (topic, partition, offset, horodatage), utiles
pour tracer chaque ligne jusqu'au message d'origine et pour rejouer les traitements.
 
Deux requêtes tournent en parallèle dans la même application :
  interactions         -> s3a://bronze/interactions/date_ingestion=AAAA-MM-JJ/*.parquet
  interactions_rejets  -> s3a://bronze/interactions_rejets/date_ingestion=AAAA-MM-JJ/*.parquet
 
Le checkpoint (dans MinIO) mémorise les offsets déjà écrits : après un arrêt, le job reprend où il
en était, sans perte ni doublon dans Bronze.
"""
import logging
 
from pyspark.sql import functions as F
 
import commun
 
log = logging.getLogger("kafka_vers_bronze")
 
 
def lire_topic(spark, topic):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", commun.env("KAFKA_BOOTSTRAP", "kafka:29092"))
            .option("subscribe", topic)
            .option("startingOffsets", commun.env("STARTING_OFFSETS", "earliest"))
            .option("maxOffsetsPerTrigger", commun.env("MAX_OFFSETS_PAR_LOT", "50000"))
            # si la rétention Kafka a supprimé des messages pas encore lus, on continue au lieu de planter
            .option("failOnDataLoss", "false")
            .load())
 
 
def vers_bronze(df_kafka):
    """Colonnes Bronze : la valeur brute + les métadonnées Kafka + la date d'ingestion (partition)."""
    return (df_kafka.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("valeur_brute"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
        .withColumn("bronze_ingere_le", F.current_timestamp())
        .withColumn("date_ingestion", F.to_date("kafka_timestamp")))
 
 
def demarrer(spark, topic, destination, nom_checkpoint):
    intervalle = commun.env("INTERVALLE_BRONZE", "30 seconds")
    requete = (vers_bronze(lire_topic(spark, topic)).writeStream
               .queryName("bronze_" + topic)
               .format("parquet")
               .option("path", destination)
               .option("checkpointLocation", commun.checkpoint(nom_checkpoint))
               .partitionBy("date_ingestion")
               .outputMode("append")
               .trigger(processingTime=intervalle)
               .start())
    log.info("requête %s démarrée : %s -> %s (toutes les %s)", requete.name, topic, destination, intervalle)
    return requete
 
 
def main():
    spark = commun.session("il08-kafka-vers-bronze")
    demarrer(spark, commun.env("TOPIC_INTERACTIONS", "interactions"),
             commun.BRONZE_INTERACTIONS, "bronze_interactions")
    demarrer(spark, commun.env("TOPIC_REJETS", "interactions_rejets"),
             commun.BRONZE_REJETS, "bronze_interactions_rejets")
    # affiche chaque lot qui a écrit des lignes, et le total depuis le démarrage
    dernier_lot, total = {}, {}
    while spark.streams.active:
        for q in spark.streams.active:
            for p in q.recentProgress:
                if p["batchId"] > dernier_lot.get(q.name, -1) and p["numInputRows"] > 0:
                    total[q.name] = total.get(q.name, 0) + p["numInputRows"]
                    log.info("[%s] lot %s : %d messages écrits dans Bronze (total : %d)",
                             q.name, p["batchId"], p["numInputRows"], total[q.name])
                if p["batchId"] > dernier_lot.get(q.name, -1):
                    dernier_lot[q.name] = p["batchId"]
        if spark.streams.awaitAnyTermination(10):
            break
    for q in spark.streams.active:
        q.stop()
 
 
if __name__ == "__main__":
    main()
 