# Partie 4 : Airflow et tableau de bord (Mohamed LOUHABI)

```
                 Airflow (scheduler + webserver, base de métadonnées PostgreSQL)
DAG reco_quotidien (@daily, chaque nuit) :
  controle_qualite >> tables_entree_ml >> produits_populaires >> entrainement_als
      >> entrainement_fpgrowth >> export_dashboard >> evaluation >> rapport
DAG maintenance_hudi (dimanche 3 h) : nettoyage_hudi

Silver (Hudi) --DAG--> Gold (Hudi) --export_dashboard--> s3a://gold/_dashboard (Parquet) --> Streamlit :8501
```

| Tâche | Opérateur | Rôle |
|---|---|---|
| `controle_qualite` | SparkSubmitOperator | Silver non vide, aucun identifiant vide, aucun doublon d'`event_id`, données reçues dans les dernières 24 h ; sinon échec et arrêt du DAG |
| `tables_entree_ml` | SparkSubmitOperator | `lakehouse/jobs/silver_vers_gold.py` (partie 2) : scores client/produit et paniers |
| `produits_populaires`, `entrainement_als`, `entrainement_fpgrowth` | SparkSubmitOperator | `traitements/jobs/lancer_traitements.py <étape> --source silver` (partie 3) |
| `export_dashboard` | SparkSubmitOperator | copie Parquet des tables Gold + 10 dernières interactions de chaque client |
| `evaluation` | PythonOperator | lit la précision@10 d'ALS et de la référence « produits populaires », l'envoie par XCom |
| `rapport` | PythonOperator | récupère le résultat par XCom et affiche le bilan du jour dans le journal de la tâche |

![Exécutions du DAG reco_quotidien dans Airflow](images/airflow-grid.png)

Les tâches s'enchaînent : chacune ne démarre que si la précédente a réussi (une nouvelle tentative après
2 minutes en cas d'échec). Le scheduler utilise le `LocalExecutor` : les jobs Spark tournent en mode `local[*]`
dans son conteneur. L'image `orchestration/Dockerfile` part d'Airflow 2.10 et y copie Spark et Java depuis l'image
`lakehouse/` : mêmes versions et mêmes jars (Hudi, S3A) que les parties 2 et 3. Les dossiers des jobs sont montés
en lecture seule, un changement de code est donc pris en compte sans reconstruire l'image.

Le tableau de bord est une petite image Python (Streamlit, pandas, pyarrow) sans Spark : il lit les copies
Parquet écrites par `export_dashboard`, car la lecture correcte d'une table Hudi demande Spark. Pages :

1. **Recommandations** : un client, ses 10 produits recommandés par ALS à côté de ses dernières interactions ;
2. **Paniers fréquents** : règles FPGrowth « qui achète A achète souvent B » (support, confiance, lift) ;
3. **Activité** : interactions par jour, produits les plus vus et les plus vendus, conversion vue → achat,
   précision@10 d'ALS.

Des **alertes** s'affichent en haut de chaque page : contrôle qualité en échec (rouge), recommandations non
recalculées depuis plus de 36 h (`ALERTE_RETARD_HEURES`), modèle ALS moins bon que la référence « produits
populaires ». Les DAG sont actifs dès le premier `docker compose up` (`is_paused_upon_creation=False`) ; au tout
premier lancement, `controle_qualite` réessaie pendant 30 minutes, le temps que Silver reçoive ses premières données.

![Page Activité du tableau de bord](images/dashboard-activite.png)

Les descriptions des produits Online Retail sont lues dans `data/online_retail_II.csv` ; Retailrocket ne publie
que des identifiants.

```bash
docker compose up -d                       # toute la plateforme, Airflow et le tableau de bord compris
# Airflow : http://localhost:8088  (AIRFLOW_ADMIN / AIRFLOW_MOT_DE_PASSE du .env, admin / admin par défaut)
# Streamlit : http://localhost:8501
docker exec airflow_scheduler airflow dags trigger reco_quotidien      # lancer une exécution tout de suite
docker exec airflow_scheduler airflow tasks states-for-dag-run reco_quotidien <run_id>
docker compose run --rm --no-deps airflow-scheduler \
    python -m unittest discover -s /opt/airflow/tests -v              # tests des DAG
```

Exécution de test (6 909 interactions dans Silver) : les 8 tâches réussissent en 4 min 30 ; précision@10 d'ALS
0,013 sur Online Retail et 0,006 sur Retailrocket. Le DAG `maintenance_hudi` parcourt les 8 tables Gold et ne
garde que les 20 derniers commits de chacune (`CALL run_clean`). La table Silver n'est pas concernée : le job
streaming de la partie 2 la nettoie lui-même à chaque lot.

| Variable | Défaut | Rôle |
|---|---|---|
| `AIRFLOW_ADMIN`, `AIRFLOW_MOT_DE_PASSE` | `admin`, `admin` | compte de l'interface Airflow |
| `AIRFLOW_SECRET_KEY` | clé de développement | clé de session du webserver |
| `AIRFLOW_SPARK_MEMOIRE` | `2g` | mémoire de chaque job Spark du DAG |
| `CONTROLE_FENETRE_HEURES` | `24` | délai dans lequel Silver doit avoir reçu des données |

---

[← Retour au README](../README.md)
