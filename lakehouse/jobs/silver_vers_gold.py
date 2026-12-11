# -*- coding: utf-8 -*-
"""Zone Silver -> zone Gold : tables Hudi agrégées, prêtes pour le ML, l'analyse et le dashboard.
 
Job batch (lancé à la main ou par le DAG Airflow quotidien de l'Étudiant 4) :
 
  gold/produits_populaires          vues, ajouts au panier, achats, CA, taux de conversion, rang
  gold/activite_journaliere         volume d'événements et utilisateurs actifs par jour et par source
  gold/scores_utilisateur_produit   feedback implicite agrégé (entrée d'ALS, Étudiant 3)
  gold/paniers                      liste des produits de chaque commande (entrée de FPGrowth, Étudiant 3)
 
Les tables « recommandations_client » et « regles_association » sont écrites dans la même zone par
les jobs MLlib de l'Étudiant 3, avec commun.ecrire_hudi().
Toutes les tables sont écrites en UPSERT : la timeline Hudi garde les versions précédentes.
"""
import argparse
import logging
 
from pyspark.sql import functions as F
 
import commun
 
log = logging.getLogger("silver_vers_gold")
 
 
def produits_populaires(silver):
    """Requête Spark SQL : popularité de chaque produit."""
    silver.createOrReplaceTempView("interactions")
    return silver.sparkSession.sql("""
        SELECT item_id,
               first(source)                                                  AS source,
               sum(CASE WHEN event_type = 'view'      THEN 1 ELSE 0 END)      AS nb_vues,
               sum(CASE WHEN event_type = 'addtocart' THEN 1 ELSE 0 END)      AS nb_ajouts_panier,
               sum(CASE WHEN event_type = 'purchase'  THEN 1 ELSE 0 END)      AS nb_achats,
               count(DISTINCT user_id)                                        AS nb_clients,
               sum(CASE WHEN event_type = 'purchase' THEN quantity ELSE 0 END) AS quantite_vendue,
               round(coalesce(sum(montant), 0), 2)                            AS chiffre_affaires,
               max(event_time)                                                AS derniere_interaction
        FROM interactions
        GROUP BY item_id
    """).selectExpr(
        "*",
        # taux de conversion vue -> achat (Retailrocket uniquement : Online Retail ne contient que des achats)
        "CASE WHEN nb_vues > 0 THEN round(nb_achats / nb_vues, 4) END AS taux_conversion",
        "dense_rank() OVER (ORDER BY nb_achats DESC, nb_ajouts_panier DESC, nb_vues DESC) AS rang",
        "current_timestamp() AS calcule_le",
    )
 
 
def activite_journaliere(silver):
    return (silver.groupBy("event_date", "source")
            .agg(F.count("*").alias("nb_evenements"),
                 F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("nb_vues"),
                 F.sum(F.when(F.col("event_type") == "addtocart", 1).otherwise(0)).alias("nb_ajouts_panier"),
                 F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("nb_achats"),
                 F.countDistinct("user_id").alias("utilisateurs_actifs"),
                 F.countDistinct("order_id").alias("nb_commandes"),
                 F.round(F.coalesce(F.sum("montant"), F.lit(0.0)), 2).alias("chiffre_affaires"))
            .withColumn("cle", F.concat_ws("|", F.col("event_date").cast("string"), "source"))
            .withColumn("calcule_le", F.current_timestamp()))
 
 
def scores_utilisateur_produit(silver):
    return (silver.groupBy("user_id", "item_id")
            .agg(F.sum("score_implicite").alias("score"),
                 F.count("*").alias("nb_interactions"),
                 F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("nb_achats"),
                 F.max("event_time").alias("derniere_interaction"),
                 F.first("source").alias("source"))
            .withColumn("cle", F.concat_ws("|", "user_id", "item_id"))
            .withColumn("calcule_le", F.current_timestamp()))
 
 
def paniers(silver):
    return (silver.filter((F.col("event_type") == "purchase") & F.col("order_id").isNotNull())
            .groupBy("order_id")
            .agg(F.first("user_id").alias("user_id"),
                 F.first("source").alias("source"),
                 F.min("event_time").alias("date_commande"),
                 F.array_sort(F.collect_set("item_id")).alias("produits"),
                 F.sum("quantity").alias("nb_articles"),
                 F.round(F.sum("montant"), 2).alias("montant"))
            .withColumn("nb_produits_distincts", F.size("produits"))
            .withColumn("calcule_le", F.current_timestamp()))
 
 
TABLES = {
    # nom : (fonction, clé d'upsert)
    "produits_populaires": (produits_populaires, "item_id"),
    "activite_journaliere": (activite_journaliere, "cle"),
    "scores_utilisateur_produit": (scores_utilisateur_produit, "cle"),
    "paniers": (paniers, "order_id"),
}
 
 
def main(argv=None):
    p = argparse.ArgumentParser(description="Calcule les tables Gold à partir de la table Hudi Silver.")
    p.add_argument("--tables", default=",".join(TABLES), help="liste séparée par des virgules")
    a = p.parse_args(argv)
 
    spark = commun.session("il08-silver-vers-gold")
    if not commun.table_existe(spark, commun.SILVER_INTERACTIONS):
        log.error("la table Silver %s n'existe pas encore (le flux Bronze -> Silver a-t-il tourné ?)",
                  commun.SILVER_INTERACTIONS)
        return 1
    silver = commun.lire_hudi(spark, commun.SILVER_INTERACTIONS).drop(
        *[c for c in ("_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key",
                      "_hoodie_partition_path", "_hoodie_file_name")]).cache()
    log.info("Silver : %d interactions", silver.count())
 
    for nom in [t.strip() for t in a.tables.split(",") if t.strip()]:
        fonction, cle = TABLES[nom]
        df = fonction(silver)
        commun.ecrire_hudi(df, commun.chemin_gold(nom), nom, cle=cle, precombine="calcule_le")
        log.info("Gold %s : %d lignes écrites", nom, commun.lire_hudi(spark, commun.chemin_gold(nom)).count())
    spark.stop()
    return 0
 
 
if __name__ == "__main__":
    raise SystemExit(main())
 