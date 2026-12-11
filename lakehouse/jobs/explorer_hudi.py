# -*- coding: utf-8 -*-
"""Outil de vérification et de démonstration du Lakehouse (soutenance).
 
  python explorer_hudi.py etat                       volumes Bronze / Silver / Gold + contrôle des doublons
  python explorer_hudi.py commits   [--table T]      timeline Hudi (un commit = un lot écrit)
  python explorer_hudi.py incremental --depuis I     lignes écrites par les commits terminés à partir de I
  python explorer_hudi.py time-travel --instant I    état de la table à l'instant I (historique)
  python explorer_hudi.py demo-upsert                prouve qu'un upsert modifie sans dupliquer (table de démo)
 
--table accepte « silver » (défaut) ou le nom d'une table Gold (ex. paniers).
"""
import argparse
from datetime import datetime, timezone
 
from pyspark.sql import functions as F
 
import commun
 
COLONNES_HUDI = ["_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key",
                 "_hoodie_partition_path", "_hoodie_file_name"]
# partie 2 : tables d'entrée du ML ; partie 3 : indicateurs Spark SQL et résultats MLlib
TABLES_GOLD = ["scores_utilisateur_produit", "paniers",
               "produits_populaires", "activite_quotidienne", "recommandations_client",
               "regles_association", "produits_associes", "metriques_modeles"]
 
 
def instant_maintenant():
    """Instant au format Hudi (AAAAMMJJhhmmssSSS, UTC comme la session Spark)."""
    return datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")[:17]
 
 
def chemin(table):
    return commun.SILVER_INTERACTIONS if table == "silver" else commun.chemin_gold(table)
 
 
def titre(t):
    print("\n" + "=" * 70 + "\n" + t + "\n" + "=" * 70)
 
 
def etat(spark, _):
    titre("BRONZE (Parquet brut dans MinIO)")
    for nom, c in (("interactions", commun.BRONZE_INTERACTIONS), ("interactions_rejets", commun.BRONZE_REJETS)):
        try:
            df = spark.read.parquet(c)
            print("%-22s %10d messages" % (nom, df.count()))
            df.groupBy("date_ingestion").count().orderBy("date_ingestion").show(10, False)
        except Exception as e:  # pas encore de données
            print("%-22s vide (%s)" % (nom, type(e).__name__))
 
    titre("SILVER (table Hudi interactions)")
    if commun.table_existe(spark, commun.SILVER_INTERACTIONS):
        s = commun.lire_hudi(spark, commun.SILVER_INTERACTIONS)
        total, distincts = s.count(), s.select("event_id").distinct().count()
        print("lignes : %d | event_id distincts : %d | doublons : %d" % (total, distincts, total - distincts))
        s.groupBy("source", "event_type").count().orderBy("source", "event_type").show(truncate=False)
        s.select("event_id", "source", "event_type", "user_id", "item_id", "event_time",
                 "score_implicite", "_hoodie_commit_time").orderBy(F.desc("_hoodie_commit_time")).show(5, False)
    else:
        print("table pas encore créée")
    try:
        print("quarantaine : %d lignes" % spark.read.parquet(commun.SILVER_QUARANTAINE).count())
        spark.read.parquet(commun.SILVER_QUARANTAINE).groupBy("raison_rejet").count().show(truncate=False)
    except Exception:
        print("quarantaine : vide")
 
    titre("GOLD (tables Hudi)")
    for t in TABLES_GOLD:
        if commun.table_existe(spark, chemin(t)):
            print("%-28s %10d lignes" % (t, commun.lire_hudi(spark, chemin(t)).count()))
        else:
            print("%-28s (pas encore créée)" % t)
    if commun.table_existe(spark, chemin("produits_populaires")):
        print("\nTop 10 des produits (table calculée par la partie 3) :")
        (commun.lire_hudi(spark, chemin("produits_populaires")).orderBy("rang")
         .select("rang", "item_id", "source", "nb_vues", "nb_paniers", "nb_achats", "chiffre_affaires")
         .show(10, False))
 
 
def timeline(spark, c):
    """Commits terminés de la table, lus dans le dossier .hoodie via l'API Java de Hudi.
    Retourne [(instant_demande, instant_fin, action)]."""
    jvm = spark._jvm
    conf = jvm.org.apache.hudi.storage.hadoop.HadoopStorageConfiguration(spark._jsc.hadoopConfiguration())
    meta = (jvm.org.apache.hudi.common.table.HoodieTableMetaClient.builder()
            .setConf(conf).setBasePath(c).build())
    instants = meta.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().getInstants()
    return [(i.requestedTime(), i.getCompletionTime(), i.getAction()) for i in instants]
 
 
def commits(spark, a):
    c = chemin(a.table)
    titre("Timeline Hudi de %s" % c)
    par_commit = {r[0]: r[1] for r in commun.lire_hudi(spark, c).groupBy("_hoodie_commit_time").count().collect()}
    print("%-20s %-20s %-8s %s" % ("instant (début)", "fin du commit", "action", "lignes dont c'est la dernière version"))
    for debut, fin, action in timeline(spark, c):
        print("%-20s %-20s %-8s %d" % (debut, fin, action, par_commit.get(debut, 0)))
    print("\n« incremental --depuis <fin d'un commit> » lit ce commit et les suivants ;"
          "\n« time-travel --instant <fin d'un commit> » montre la table juste après ce commit.")
 
 
def incremental(spark, a):
    c = chemin(a.table)
    titre("Requête incrémentale sur %s : commits terminés à partir de %s" % (c, a.depuis))
    df = (spark.read.format("hudi")
          .option("hoodie.datasource.query.type", "incremental")
          .option("hoodie.datasource.read.begin.instanttime", a.depuis)
          .load(c))
    print("%d lignes nouvelles ou modifiées" % df.count())
    df.drop(*COLONNES_HUDI[1:]).show(a.lignes, False)
 
 
def time_travel(spark, a):
    c = chemin(a.table)
    titre("Time travel : %s tel qu'il était à l'instant %s" % (c, a.instant))
    avant = spark.read.format("hudi").option("as.of.instant", a.instant).load(c)
    print("lignes à cet instant : %d | aujourd'hui : %d" % (avant.count(), commun.lire_hudi(spark, c).count()))
    avant.drop(*COLONNES_HUDI[1:]).show(a.lignes, False)
 
 
def demo_upsert(spark, a):
    """Copie 5 interactions de Silver dans une table de démo, puis les modifie par upsert."""
    demo = "s3a://%s/demo_upsert" % commun.BUCKET_SILVER
    src = commun.lire_hudi(spark, commun.SILVER_INTERACTIONS).drop(*COLONNES_HUDI).limit(5).cache()
    if src.count() == 0:
        print("Silver est vide : lancez d'abord le producteur et les flux Bronze/Silver.")
        return
    opts = commun.options_hudi("demo_upsert", "event_id", "ingested_at", "event_month")
 
    titre("1) insertion de 5 lignes")
    src.write.format("hudi").options(**opts).mode("overwrite").save(demo)
    v1 = commun.lire_hudi(spark, demo)
    instant_v1 = v1.agg(F.max("_hoodie_commit_time")).first()[0]
    # Hudi 1.x : la requête incrémentale part d'un instant de *fin* de commit (inclus).
    # On note l'heure juste après le commit 1 pour ne récupérer que ce qui suit.
    apres_v1 = instant_maintenant()
    v1.select("_hoodie_commit_time", "event_id", "event_type", "quantity", "ingested_at").show(truncate=False)
 
    titre("2) upsert : mêmes event_id, quantité x10 et ingested_at plus récent + 1 nouvelle ligne")
    modif = (src.limit(2).withColumn("quantity", F.col("quantity") * 10)
             .withColumn("ingested_at", F.current_timestamp()))
    nouvelle = (src.limit(1).withColumn("event_id", F.concat(F.lit("demo_"), F.col("event_id")))
                .withColumn("ingested_at", F.current_timestamp()))
    modif.unionByName(nouvelle).write.format("hudi").options(**opts).mode("append").save(demo)
    v2 = commun.lire_hudi(spark, demo)
    v2.select("_hoodie_commit_time", "event_id", "event_type", "quantity", "ingested_at") \
      .orderBy("_hoodie_commit_time").show(truncate=False)
    print("=> 5 + 1 nouvelle = %d lignes (les 2 lignes modifiées n'ont pas été dupliquées)" % v2.count())
 
    titre("3) requête incrémentale : seulement ce qui a changé depuis le commit 1")
    (spark.read.format("hudi").option("hoodie.datasource.query.type", "incremental")
     .option("hoodie.datasource.read.begin.instanttime", apres_v1).load(demo)
     .select("_hoodie_commit_time", "event_id", "quantity").show(truncate=False))
 
    titre("4) time travel : la table telle qu'elle était au commit 1 (%s)" % instant_v1)
    (spark.read.format("hudi").option("as.of.instant", instant_v1).load(demo)
     .select("_hoodie_commit_time", "event_id", "quantity").show(truncate=False))
 
 
def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("commande", choices=["etat", "commits", "incremental", "time-travel", "demo-upsert"])
    p.add_argument("--table", default="silver")
    p.add_argument("--depuis", default="0", help="instant Hudi de départ (ex. 20261208153000000)")
    p.add_argument("--instant", help="instant Hudi pour le time travel")
    p.add_argument("--lignes", type=int, default=10)
    a = p.parse_args()
    if a.commande == "time-travel" and not a.instant:
        p.error("--instant est obligatoire (voir la commande « commits »)")
    spark = commun.session("il08-explorer-hudi")
    {"etat": etat, "commits": commits, "incremental": incremental,
     "time-travel": time_travel, "demo-upsert": demo_upsert}[a.commande](spark, a)
    spark.stop()
 
 
if __name__ == "__main__":
    main()
 