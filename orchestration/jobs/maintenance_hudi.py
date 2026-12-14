# -*- coding: utf-8 -*-
"""Maintenance hebdomadaire des tables Hudi de la zone Gold (DAG maintenance_hudi).

Chaque calcul du DAG quotidien crée un nouveau commit Hudi, donc de nouvelles versions de
fichiers. Le « cleaner » de Hudi supprime les versions trop anciennes pour garder un stockage
raisonnable : on ne garde que les HUDI_COMMITS_CONSERVES derniers commits (time travel possible
sur cette période).

Seules les tables Gold sont nettoyées ici : elles ne sont écrites que par le DAG. La table Silver
est écrite en continu par le job streaming de la partie 2, qui la nettoie lui-même à chaque lot
(nettoyage automatique de Hudi) : un second écrivain en même temps pourrait entrer en conflit.
"""
import logging
import os

import commun

log = logging.getLogger("maintenance_hudi")

TABLES_GOLD = ["produits_populaires", "activite_quotidienne", "recommandations_client",
               "regles_association", "produits_associes", "metriques_modeles",
               "scores_utilisateur_produit", "paniers"]


def main():
    garder = int(os.environ.get("HUDI_COMMITS_CONSERVES", "20"))
    spark = commun.session("il08-maintenance-hudi")
    bilan = {}
    for t in TABLES_GOLD:
        chemin = commun.chemin_gold(t)
        if not commun.table_existe(spark, chemin):
            continue
        # les procédures Hudi (CALL ...) travaillent sur une table SQL : on la déclare sur son dossier
        spark.sql("CREATE TABLE IF NOT EXISTS gold_%s USING hudi LOCATION '%s'" % (t, chemin))
        commits = spark.sql("CALL show_commits(table => 'gold_%s', limit => 1000)" % t).count()
        nettoyage = spark.sql("CALL run_clean(table => 'gold_%s', retain_commits => %d)" % (t, garder)).collect()
        supprimes = sum(r["total_files_deleted"] or 0 for r in nettoyage)
        bilan[t] = {"commits": commits, "fichiers_supprimes": supprimes}
        log.info("%s : %d commits, %d anciens fichiers supprimés", t, commits, supprimes)
    spark.stop()
    log.info("maintenance terminée : %s", bilan)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
