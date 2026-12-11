# -*- coding: utf-8 -*-
"""Zone Bronze -> zone Silver : table Hudi « interactions » nettoyée et dédoublonnée.
 
Job Spark Structured Streaming qui suit les nouveaux fichiers Parquet de Bronze. Pour chaque lot :
  1. parse la valeur JSON brute avec le schéma du topic ;
  2. contrôle et nettoie (types, champs obligatoires, valeurs autorisées, dates) ;
  3. envoie les lignes invalides en quarantaine (avec la raison) ;
  4. dédoublonne dans le lot sur event_id ;
  5. fait un UPSERT dans la table Hudi Copy-on-Write (clé event_id, version la plus récente
     selon ingested_at). Un message relu deux fois (BOUCLE=true, rejeu Kafka...) ne crée donc
     jamais de doublon dans Silver.
"""
import logging
import time
 
from pyspark.sql import Window
from pyspark.sql import functions as F
 
import commun
 
log = logging.getLogger("bronze_vers_silver")
 
TABLE = "interactions"
SCHEMA_BRONZE = ("kafka_key STRING, valeur_brute STRING, kafka_topic STRING, kafka_partition INT, "
                 "kafka_offset LONG, kafka_timestamp TIMESTAMP, bronze_ingere_le TIMESTAMP, "
                 "date_ingestion DATE")
 
 
def nettoyer(bronze):
    """Retourne (valides, invalides). Fonction pure : testée dans tests/test_nettoyage.py."""
    d = bronze.withColumn("m", F.from_json("valeur_brute", commun.SCHEMA_INTERACTION))
    m = F.col("m")
    propre = d.select(
        F.trim(m.event_id).alias("event_id"),
        F.lower(F.trim(m.source)).alias("source"),
        F.lower(F.trim(m.event_type)).alias("event_type"),
        F.trim(m.user_id).alias("user_id"),
        F.trim(m.item_id).alias("item_id"),
        F.to_timestamp(m.event_time).alias("event_time"),
        F.nullif(F.trim(m.order_id), F.lit("")).alias("order_id"),
        F.coalesce(m.quantity, F.lit(1)).alias("quantity"),
        m.price.alias("price"),
        F.nullif(F.trim(m.country), F.lit("")).alias("country"),
        F.to_timestamp(m.ingested_at).alias("ingested_at"),
        F.col("kafka_partition"), F.col("kafka_offset"), F.col("kafka_timestamp"),
        F.col("valeur_brute"),
    )
 
    # première règle non respectée = raison du rejet (null si la ligne est valide)
    raison = (F.when(F.col("event_id").isNull(), "JSON illisible ou event_id manquant")
              .when(F.col("user_id").isNull() | (F.col("user_id") == ""), "user_id manquant")
              .when(F.col("item_id").isNull() | (F.col("item_id") == ""), "item_id manquant")
              .when(~F.col("event_type").isin(*commun.TYPES_EVENEMENT), "event_type inconnu")
              .when(F.col("event_time").isNull(), "event_time invalide")
              .when(F.col("quantity") <= 0, "quantité négative ou nulle")
              .when(F.col("price").isNotNull() & (F.col("price") <= 0), "prix négatif ou nul"))
    propre = propre.withColumn("raison_rejet", raison)
 
    invalides = (propre.filter(F.col("raison_rejet").isNotNull())
                 .select("valeur_brute", "raison_rejet", "kafka_partition", "kafka_offset", "kafka_timestamp")
                 .withColumn("date_rejet", F.current_date()))
 
    score = F.lit(None).cast("double")
    for t, s in commun.SCORES_IMPLICITES.items():
        score = F.when(F.col("event_type") == t, F.lit(s)).otherwise(score)
 
    valides = (propre.filter(F.col("raison_rejet").isNull())
               .drop("raison_rejet", "valeur_brute")
               # un message sans ingested_at reste valide : on prend l'horodatage Kafka
               .withColumn("ingested_at", F.coalesce("ingested_at", "kafka_timestamp"))
               .withColumn("montant", F.when(F.col("price").isNotNull(),
                                             F.round(F.col("price") * F.col("quantity"), 2)))
               .withColumn("score_implicite", score)
               .withColumn("event_date", F.to_date("event_time"))
               .withColumn("event_month", F.date_format("event_time", "yyyy-MM"))
               .withColumn("silver_maj_le", F.current_timestamp()))
    return valides, invalides
 
 
def dedoublonner(df):
    """Garde une seule ligne par event_id dans le lot : la plus récemment ingérée."""
    w = Window.partitionBy("event_id").orderBy(F.col("ingested_at").desc(), F.col("kafka_offset").desc())
    return df.withColumn("_rang", F.row_number().over(w)).filter("_rang = 1").drop("_rang")
 
 
def traiter_lot(lot, batch_id):
    if lot.isEmpty():
        return
    lot = lot.persist()
    valides, invalides = nettoyer(lot)
    valides = dedoublonner(valides).persist()
    n_valides, n_invalides = valides.count(), invalides.count()
    if n_valides:
        commun.ecrire_hudi(valides, commun.SILVER_INTERACTIONS, TABLE,
                           cle="event_id", precombine="ingested_at", partition="event_month")
    if n_invalides:
        invalides.write.mode("append").partitionBy("date_rejet").parquet(commun.SILVER_QUARANTAINE)
    log.info("lot %s : %d interactions upsertées dans Silver, %d en quarantaine", batch_id, n_valides, n_invalides)
    valides.unpersist()
    lot.unpersist()
 
 
def main():
    spark = commun.session("il08-bronze-vers-silver")
    intervalle = commun.env("INTERVALLE_SILVER", "1 minute")
    # au tout premier démarrage, Bronze est encore vide : on attend son premier fichier
    while not commun.chemin_existe(spark, commun.BRONZE_INTERACTIONS):
        log.info("en attente des premières données dans %s ...", commun.BRONZE_INTERACTIONS)
        time.sleep(15)
    flux = (spark.readStream.schema(SCHEMA_BRONZE)
            .option("maxFilesPerTrigger", commun.env("MAX_FICHIERS_PAR_LOT", "200"))
            .parquet(commun.BRONZE_INTERACTIONS))
    requete = (flux.writeStream
               .queryName("silver_interactions")
               .foreachBatch(traiter_lot)
               .option("checkpointLocation", commun.checkpoint("silver_interactions"))
               .trigger(processingTime=intervalle)
               .start())
    log.info("Bronze %s -> Silver Hudi %s (toutes les %s)", commun.BRONZE_INTERACTIONS,
             commun.SILVER_INTERACTIONS, intervalle)
    requete.awaitTermination()
 
 
if __name__ == "__main__":
    main()
 