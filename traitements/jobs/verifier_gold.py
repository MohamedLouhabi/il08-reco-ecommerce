# -*- coding: utf-8 -*-
"""Affiche le contenu des tables Gold produites par la partie 3 (contrôle / démonstration).

    spark-submit traitements/jobs/verifier_gold.py [--client <user_id>] [--produit <item_id>]
"""
import argparse

from pyspark.sql import functions as F

import commun

TABLES = ["produits_populaires", "activite_quotidienne", "recommandations_client",
          "regles_association", "produits_associes", "metriques_modeles"]


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--client", help="affiche les recommandations de ce client")
    a.add_argument("--produit", help="affiche les produits achetés avec ce produit")
    args = a.parse_args()

    spark = commun.session("il08-verifier-gold")
    manquantes = []
    for table in TABLES:
        chemin = commun.chemin_gold(table)
        if not commun.table_existe(spark, chemin):
            manquantes.append(table)
            print("--- %s : ABSENTE (%s)" % (table, chemin))
            continue
        df = commun.lire_hudi(spark, chemin)
        df = df.drop(*[c for c in df.columns if c.startswith("_hoodie")])
        print("--- %s : %d lignes" % (table, df.count()))
        if table == "produits_populaires":
            df = df.orderBy("rang")
        elif table == "metriques_modeles":
            df = df.orderBy(F.desc("genere_le"))
        df.show(5, truncate=80)

    if args.client:
        (commun.lire_hudi(spark, commun.chemin_gold("recommandations_client"))
         .where(F.col("user_id") == args.client)
         .select(F.explode("recommandations").alias("r")).select("r.*").show(truncate=False))
    if args.produit:
        (commun.lire_hudi(spark, commun.chemin_gold("produits_associes"))
         .where(F.col("item_id") == args.produit)
         .select(F.explode("associes").alias("a")).select("a.*").show(truncate=False))
    spark.stop()
    print("OK : toutes les tables Gold sont présentes" if not manquantes
          else "Tables absentes : %s" % ", ".join(manquantes))


if __name__ == "__main__":
    main()
