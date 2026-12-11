# -*- coding: utf-8 -*-
"""Point d'entrée des traitements Spark (partie Étudiant 3) : Silver -> Gold.

    spark-submit traitements/jobs/lancer_traitements.py [etape ...] [--source auto|silver|kafka|fichier:<chemin>]

Étapes : populaires (Spark SQL), als (MLlib ALS), fpgrowth (MLlib FPGrowth), tout (défaut).
Une seule session Spark et une seule lecture des interactions pour toutes les étapes demandées.
Code de sortie 1 en cas d'échec : utilisable tel quel par une tâche Airflow (partie 4).
"""
import argparse
import logging
import sys
import time

import commun
import donnees
import produits_populaires
import recommandations_als
import regles_association

log = logging.getLogger("traitements")

ETAPES = {
    "populaires": produits_populaires.executer,
    "als": recommandations_als.executer,
    "fpgrowth": regles_association.executer,
}


def arguments(argv):
    a = argparse.ArgumentParser(description="Traitements Spark IL-08 : interactions -> zone Gold")
    a.add_argument("etapes", nargs="*", default=["tout"], choices=["tout"] + list(ETAPES))
    a.add_argument("--source", default=None,
                   help="auto (défaut), silver, kafka ou fichier:<chemin> (variable SOURCE_INTERACTIONS)")
    args = a.parse_args(argv)
    args.etapes = list(ETAPES) if "tout" in args.etapes else list(dict.fromkeys(args.etapes))
    return args


def main(argv=None):
    args = arguments(argv)
    spark = commun.session("il08-traitements-" + "-".join(args.etapes))
    bilan = {}
    try:
        debut = time.time()
        interactions = donnees.charger_interactions(spark, args.source)
        for etape in args.etapes:
            t = time.time()
            log.info("=== étape %s", etape)
            bilan.update(ETAPES[etape](spark, interactions))
            log.info("=== étape %s terminée en %.0f s", etape, time.time() - t)
        log.info("Traitements terminés en %.0f s : %s", time.time() - debut, bilan)
        return 0
    except Exception:
        log.exception("échec des traitements")
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
