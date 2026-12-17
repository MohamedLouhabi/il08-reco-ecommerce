# Partie 2 : Data Lake et Lakehouse Hudi (Maryam OUBLAL)

Le flux du topic `interactions` est rangé dans le lac MinIO en trois zones. Guide détaillé :
[`lakehouse/GUIDE_PARTIE2.md`](../lakehouse/GUIDE_PARTIE2.md).

```
Kafka « interactions » --(Structured Streaming)--> BRONZE  s3a://bronze/interactions
                                                   Parquet : message JSON brut + métadonnées Kafka
                       --(Structured Streaming, foreachBatch + upsert Hudi)--> SILVER  s3a://silver/interactions
                                                   table Hudi COW, clé event_id, partition event_month
                                                   lignes invalides -> s3a://silver/_quarantaine
                       --(job batch, lancé par Airflow)--> GOLD  s3a://gold/<table>
```

## Services

| Service | Job | Démarrage |
|---|---|---|
| `minio`, `minio-init` | stockage S3, création des buckets `bronze`, `silver`, `gold` | `up` |
| `spark-bronze` | `kafka_vers_bronze.py` : topics `interactions` et `interactions_rejets` → Bronze, toutes les 30 s | `up` (streaming continu) |
| `spark-silver` | `bronze_vers_silver.py` : nettoyage, quarantaine, dédoublonnage, upsert Hudi → Silver, toutes les minutes | `up` (streaming continu) |
| `spark-gold` | `silver_vers_gold.py` : `scores_utilisateur_produit` (entrée ALS) et `paniers` (entrée FPGrowth) | à la demande ou Airflow (profil `batch`) |

Toutes les images Spark partagent `lakehouse/` : Spark 3.5.10, Apache Hudi 1.0.2, connecteur S3A et connecteur Kafka.
`jobs/commun.py` regroupe la session Spark, les chemins des zones, le schéma du topic (`SCHEMA_INTERACTION`), les
scores implicites (vue 1, panier 3, achat 5) et les fonctions `ecrire_hudi()` / `lire_hudi()`.

## Choix techniques

- **Bronze en Parquet** : la valeur JSON du message est gardée telle quelle (colonne `valeur_brute`) avec le topic,
  la partition, l'offset et l'horodatage Kafka. Silver peut toujours être reconstruite depuis Bronze.
- **Checkpoints dans MinIO** : après un arrêt, chaque job streaming reprend là où il s'était arrêté.
- **Silver en Hudi Copy-on-Write** : clé `event_id`, precombine `ingested_at`. Un message reçu deux fois donne une
  seule ligne (upsert). Partition par mois (`event_month`) pour éviter les petits fichiers.
- **Quarantaine** : une ligne invalide n'est pas perdue, elle est stockée avec la raison du rejet.
- **Gold en upsert Hudi** : chaque calcul crée un commit ; la timeline Hudi permet le time travel.

<table>
  <tr>
    <td width="50%"><img src="images/minio-buckets.png" alt="Buckets MinIO"><br><sub>Les trois zones du lac dans la console MinIO</sub></td>
    <td width="50%"><img src="images/minio-silver.png" alt="Table Hudi Silver"><br><sub>Table Hudi <code>silver/interactions</code>, partitionnée par mois</sub></td>
  </tr>
</table>

## Lancer et vérifier

```bash
docker compose up -d --build                  # spark-bronze et spark-silver démarrent avec la plateforme
docker compose logs -f spark-silver           # « lot N : X interactions upsertées dans Silver, Y en quarantaine »
docker compose run --rm spark-gold            # zone Gold (partie 2)
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py etat          # volumes + doublons
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py commits       # timeline Hudi
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py demo-upsert   # démo d'upsert
docker compose run --rm --no-deps spark-silver python3 -m pytest -q tests                     # 11 tests
```

Preuve de non-duplication : relancer un producteur sur les mêmes lignes
(`docker compose up -d --force-recreate producteur-retailrocket`) : Bronze reçoit les messages une seconde fois,
mais le nombre de lignes de Silver ne change pas.

---

[← Retour au README](../README.md)
