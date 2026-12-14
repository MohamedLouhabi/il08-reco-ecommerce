# -*- coding: utf-8 -*-
"""Export de la zone Gold pour le tableau de bord (tâche « export_dashboard » du DAG).

Les tables Gold sont des tables Hudi : pour les lire correctement (dernière version de chaque
ligne), il faut Spark. Le tableau de bord Streamlit, lui, est une petite application Python sans
Spark. Ce job écrit donc une copie Parquet simple de chaque table Gold, remplacée à chaque
exécution du DAG, dans s3a://gold/_dashboard/<table>.

Il ajoute aussi « historique_client » : les 10 dernières interactions de chaque client qui a des
recommandations (page Recommandations du tableau de bord), et écrit les dernières métriques ALS
dans un fichier JSON lu par la tâche « evaluation » du DAG.
"""
import argparse
import json
import logging
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

import commun

log = logging.getLogger("exporter_dashboard")

TABLES_GOLD = ["produits_populaires", "activite_quotidienne", "recommandations_client",
               "regles_association", "produits_associes", "metriques_modeles"]
DOSSIER = commun.chemin_gold("_dashboard")


def sans_colonnes_hudi(df):
    return df.drop(*[c for c in df.columns if c.startswith("_hoodie")])


def historique_client(silver, recommandations, n=10):
    """Les n dernières interactions de chaque client qui a des recommandations."""
    clients = recommandations.select("user_id").distinct()
    w = Window.partitionBy("user_id").orderBy(F.col("event_time").desc())
    return (silver.join(clients, "user_id")
            .withColumn("rang", F.row_number().over(w))
            .filter(F.col("rang") <= n)
            .select("user_id", "rang", "source", "event_type", "item_id", "event_time", "quantity", "price"))


def dernieres_metriques(metriques):
    """Dernière évaluation ALS de chaque source : {source: {precisionAtK, ..., reference_populaires}}."""
    w = Window.partitionBy("source").orderBy(F.col("genere_le").desc())
    lignes = (metriques.filter(F.col("modele") == "als")
              .withColumn("r", F.row_number().over(w)).filter("r = 1").collect())
    resultat = {}
    for l in lignes:
        m = json.loads(l["metriques"] or "{}")
        resultat[l["source"]] = {"run_id": l["run_id"], "evaluation": m.get("evaluation"),
                                 "clients": m.get("clients"), "produits": m.get("produits")}
    return resultat


def main(argv=None):
    p = argparse.ArgumentParser(description="Export Parquet de la zone Gold pour le tableau de bord")
    p.add_argument("--rapport", default="/opt/airflow/rapports/metriques.json")
    a = p.parse_args(argv)

    spark = commun.session("il08-export-dashboard")
    tables = {}
    for t in TABLES_GOLD:
        chemin = commun.chemin_gold(t)
        if not commun.table_existe(spark, chemin):
            log.warning("table Gold %s absente : ignorée", t)
            continue
        df = sans_colonnes_hudi(commun.lire_hudi(spark, chemin)).cache()
        df.coalesce(1).write.mode("overwrite").parquet("%s/%s" % (DOSSIER, t))
        tables[t] = df
        log.info("export %s : %d lignes", t, df.count())

    if "recommandations_client" in tables and commun.table_existe(spark, commun.SILVER_INTERACTIONS):
        silver = commun.lire_hudi(spark, commun.SILVER_INTERACTIONS)
        hist = historique_client(silver, tables["recommandations_client"])
        hist.repartition("source").write.mode("overwrite").parquet("%s/historique_client" % DOSSIER)
        log.info("export historique_client terminé")

    metriques = dernieres_metriques(tables["metriques_modeles"]) if "metriques_modeles" in tables else {}
    spark.stop()

    os.makedirs(os.path.dirname(a.rapport) or ".", exist_ok=True)
    with open(a.rapport, "w", encoding="utf-8") as f:
        json.dump(metriques, f, ensure_ascii=False, indent=2)
    log.info("métriques ALS : %s", json.dumps(metriques))
    return 0 if tables else 1


if __name__ == "__main__":
    raise SystemExit(main())
