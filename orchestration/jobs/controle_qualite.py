# -*- coding: utf-8 -*-
"""Contrôle qualité de la table Silver (tâche « controle_qualite » du DAG reco_quotidien).

Vérifie, avant les traitements du jour :
  - que la table Silver existe et n'est pas vide ;
  - qu'aucune interaction n'a un identifiant vide (event_id, user_id, item_id) ;
  - qu'il n'y a pas de doublon sur event_id (l'upsert Hudi doit les empêcher) ;
  - que Silver a reçu des données récemment (CONTROLE_FENETRE_HEURES, 24 h par défaut).

Le résultat est écrit dans un fichier JSON (lu ensuite par la tâche « rapport » du DAG).
Code de sortie 1 si un contrôle échoue : la tâche Airflow passe en échec et les tâches
suivantes ne sont pas lancées (on ne recalcule pas les recommandations sur des données douteuses).
"""
import argparse
import json
import logging
import os

from pyspark.sql import functions as F

import commun

log = logging.getLogger("controle_qualite")


def controler(silver, fenetre_heures):
    """Calcule les indicateurs et la liste des erreurs. Fonction pure, testée sans MinIO."""
    total = silver.count()
    vide = lambda c: F.col(c).isNull() | (F.trim(F.col(c)) == "")
    ids_vides = silver.filter(vide("event_id") | vide("user_id") | vide("item_id")).count()
    doublons = total - silver.select("event_id").distinct().count()
    limite = F.current_timestamp() - F.expr("INTERVAL %d HOURS" % fenetre_heures)
    recents = silver.filter(F.col("silver_maj_le") >= limite).count()
    par_source = {r["source"]: r["count"] for r in silver.groupBy("source").count().collect()}

    erreurs = []
    if total == 0:
        erreurs.append("la table Silver est vide")
    if ids_vides:
        erreurs.append("%d interactions avec un identifiant vide" % ids_vides)
    if doublons:
        erreurs.append("%d doublons sur event_id" % doublons)
    if recents == 0:
        erreurs.append("aucune nouvelle interaction depuis %d h (les producteurs tournent-ils ?)" % fenetre_heures)
    return {
        "interactions": total,
        "identifiants_vides": ids_vides,
        "doublons_event_id": doublons,
        "nouvelles_interactions": recents,
        "fenetre_heures": fenetre_heures,
        "par_source": par_source,
        "erreurs": erreurs,
        "ok": not erreurs,
    }


def publier(spark, resultat):
    """Dernier résultat du contrôle, lu par le tableau de bord pour afficher une alerte en cas d'échec."""
    ligne = (bool(resultat["ok"]), " ; ".join(resultat["erreurs"]),
             int(resultat.get("interactions", 0)), int(resultat.get("nouvelles_interactions", 0)))
    (spark.createDataFrame([ligne], "ok boolean, erreurs string, interactions long, nouvelles_interactions long")
     .withColumn("verifie_le", F.current_timestamp())
     .coalesce(1).write.mode("overwrite").parquet(commun.chemin_gold("_dashboard/controle_qualite")))


def main(argv=None):
    p = argparse.ArgumentParser(description="Contrôle qualité de la table Silver")
    p.add_argument("--rapport", default="/opt/airflow/rapports/controle.json", help="fichier JSON du résultat")
    a = p.parse_args(argv)
    fenetre = int(os.environ.get("CONTROLE_FENETRE_HEURES", "24"))

    spark = commun.session("il08-controle-qualite")
    try:
        if not commun.table_existe(spark, commun.SILVER_INTERACTIONS):
            resultat = {"ok": False, "erreurs": ["la table Silver n'existe pas encore (le flux Bronze -> Silver a-t-il tourné ?)"]}
        else:
            resultat = controler(commun.lire_hudi(spark, commun.SILVER_INTERACTIONS), fenetre)
        try:
            publier(spark, resultat)
        except Exception as e:  # l'alerte du tableau de bord ne doit pas faire échouer le contrôle lui-même
            log.warning("résultat non publié pour le tableau de bord : %s", e)
    finally:
        spark.stop()

    os.makedirs(os.path.dirname(a.rapport) or ".", exist_ok=True)
    with open(a.rapport, "w", encoding="utf-8") as f:
        json.dump(resultat, f, ensure_ascii=False, indent=2)
    log.info("contrôle qualité : %s", json.dumps(resultat, ensure_ascii=False))
    if not resultat["ok"]:
        log.error("contrôle qualité en échec : %s", " ; ".join(resultat["erreurs"]))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
