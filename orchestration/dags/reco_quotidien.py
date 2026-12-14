# -*- coding: utf-8 -*-
"""DAG reco_quotidien (partie 4) : régénère chaque nuit les recommandations.

    controle_qualite >> tables_entree_ml >> produits_populaires >> entrainement_als
        >> entrainement_fpgrowth >> export_dashboard >> evaluation >> rapport

- Les tâches Spark sont lancées avec SparkSubmitOperator (Spark en mode local dans le conteneur).
- Elles s'exécutent l'une après l'autre : chaque tâche ne démarre que si la précédente a réussi.
  Si le contrôle qualité échoue, rien n'est recalculé.
- La tâche « evaluation » envoie la précision@10 d'ALS par XCom à la tâche « rapport ».
"""
import json
import os
from datetime import datetime, timedelta

# Import de la classe DAG et des opérateurs
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Emplacement des jobs PySpark dans le conteneur (dossiers du dépôt montés par docker-compose)
JOBS = "/opt/airflow/jobs"
RAPPORTS = "/opt/airflow/rapports"
PYTHONPATH = ":".join([JOBS + "/lakehouse", JOBS + "/traitements", JOBS + "/orchestration"])


def job_spark(task_id, script, *arguments, **options):
    """Une tâche qui lance un job PySpark avec spark-submit."""
    return SparkSubmitOperator(
        task_id=task_id,
        conn_id="spark_local",                 # Spark en mode local[*] (variable AIRFLOW_CONN_SPARK_LOCAL)
        application=script,                    # script PySpark à exécuter
        application_args=list(arguments),      # arguments passés au script
        name="il08-" + task_id,
        driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "2g"),
        # les jobs importent commun.py (partie 2) et les modules de la partie 3
        env_vars={"PYTHONPATH": PYTHONPATH},
        conf={"spark.executorEnv.PYTHONPATH": PYTHONPATH},
        **options,
    )


# Tâche « evaluation » : lit les métriques ALS écrites par export_dashboard et les envoie par XCom
def evaluer(ti, ds):
    with open("%s/metriques_%s.json" % (RAPPORTS, ds), encoding="utf-8") as f:
        metriques = json.load(f)
    precision = {}
    for source, m in metriques.items():
        ev = m.get("evaluation") or {}
        precision[source] = {
            "als": (ev.get("als") or {}).get("precisionAtK"),
            "populaires": (ev.get("reference_populaires") or {}).get("precisionAtK"),
        }
        print("%s : précision@10 ALS = %s, référence produits populaires = %s"
              % (source, precision[source]["als"], precision[source]["populaires"]))
    # Envoi de la valeur vers XCom (key = identifiant de la donnée, value = valeur à transmettre)
    ti.xcom_push(key="precision_at_10", value=precision)


# Tâche « rapport » : récupère les résultats des tâches précédentes et affiche le bilan du jour
def rapport(ti, ds):
    with open("%s/controle_%s.json" % (RAPPORTS, ds), encoding="utf-8") as f:
        controle = json.load(f)
    # Récupération de la valeur stockée dans XCom par la tâche « evaluation »
    precision = ti.xcom_pull(task_ids="evaluation", key="precision_at_10")
    print("===== Bilan du %s =====" % ds)
    print("Silver : %s interactions, %s nouvelles sur %s h, par source : %s"
          % (controle["interactions"], controle["nouvelles_interactions"],
             controle["fenetre_heures"], controle["par_source"]))
    for source, p in (precision or {}).items():
        print("ALS %s : précision@10 = %s (référence populaires : %s)" % (source, p["als"], p["populaires"]))


with DAG(
    # Nom unique du DAG
    dag_id="reco_quotidien",
    description="Contrôle qualité, produits populaires, ALS, FPGrowth et export pour le tableau de bord",
    # Date de début d'exécution du DAG
    start_date=datetime(2026, 12, 1),
    # Exécution quotidienne (à minuit)
    schedule="@daily",
    # Désactive l'exécution rétroactive
    catchup=False,
    # une seule exécution à la fois (les jobs Spark se partagent la mémoire)
    max_active_runs=1,
    # le DAG est actif dès le premier « docker compose up » (pas besoin de l'activer dans l'interface)
    is_paused_upon_creation=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "owner": "etudiant4"},
    tags=["il08", "recommandation"],
) as dag:

    # au premier lancement de la plateforme, Silver peut encore être vide : on réessaie pendant 30 minutes
    controle_qualite = job_spark("controle_qualite", JOBS + "/orchestration/controle_qualite.py",
                                 "--rapport", RAPPORTS + "/controle_{{ ds }}.json",
                                 retries=6, retry_delay=timedelta(minutes=5))
    # tables d'entrée du ML de la partie 2 (scores client/produit, paniers)
    tables_entree_ml = job_spark("tables_entree_ml", JOBS + "/lakehouse/silver_vers_gold.py")
    # étapes de la partie 3, lues depuis la table Silver
    produits_populaires = job_spark("produits_populaires", JOBS + "/traitements/lancer_traitements.py",
                                    "populaires", "--source", "silver")
    entrainement_als = job_spark("entrainement_als", JOBS + "/traitements/lancer_traitements.py",
                                 "als", "--source", "silver")
    entrainement_fpgrowth = job_spark("entrainement_fpgrowth", JOBS + "/traitements/lancer_traitements.py",
                                      "fpgrowth", "--source", "silver")
    export_dashboard = job_spark("export_dashboard", JOBS + "/orchestration/exporter_dashboard.py",
                                 "--rapport", RAPPORTS + "/metriques_{{ ds }}.json")

    evaluation = PythonOperator(task_id="evaluation", python_callable=evaluer)
    bilan = PythonOperator(task_id="rapport", python_callable=rapport)

    # Dépendances entre les tâches : chacune attend que la précédente ait réussi
    (controle_qualite >> tables_entree_ml >> produits_populaires >> entrainement_als
     >> entrainement_fpgrowth >> export_dashboard >> evaluation >> bilan)
