# Partie 2 : Data Lake (MinIO) et Lakehouse Apache Hudi

Cette partie récupère le flux du topic Kafka `interactions` (partie 1) et le range dans le lac en
trois zones :

```
Kafka « interactions » ──(Spark Structured Streaming)──► BRONZE  s3a://bronze/interactions
                                                          Parquet, message JSON brut + métadonnées Kafka
                                                              │
                                   (Spark Structured Streaming, foreachBatch + upsert Hudi)
                                                              ▼
                                                          SILVER  s3a://silver/interactions
                                                          table Hudi COW, clé event_id, partition event_month
                                                          lignes invalides -> s3a://silver/_quarantaine
                                                              │
                                                 (job batch Spark SQL, lancé par Airflow)
                                                              ▼
                                                          GOLD    s3a://gold/<table>
                                                          produits_populaires, activite_journaliere,
                                                          scores_utilisateur_produit (entrée ALS),
                                                          paniers (entrée FPGrowth)
                                                          + recommandations_client, regles_association (partie 3)
```

## Fichiers

| Fichier | Rôle |
|---|---|
| `lakehouse/Dockerfile` | Image Spark 3.5 (Java 11) avec le connecteur Kafka, `hadoop-aws` (S3A pour MinIO) et le bundle Hudi 1.0.2 |
| `lakehouse/conf/` | Logs Spark réduits, option Java du driver |
| `lakehouse/jobs/verifier_installation.py` | Test rapide de l'image : mini table Hudi dans MinIO avec un upsert |
| `lakehouse/jobs/commun.py` | Session Spark (MinIO + Hudi), chemins des zones, schéma du topic, fonction `ecrire_hudi()` |
| `lakehouse/jobs/kafka_vers_bronze.py` | Consommateur Structured Streaming : `interactions` et `interactions_rejets` vers Bronze |
| `lakehouse/jobs/bronze_vers_silver.py` | Nettoyage, contrôle qualité, dédoublonnage, upsert dans la table Hudi Silver |
| `lakehouse/jobs/silver_vers_gold.py` | Tables Gold (Spark SQL + DataFrames), en upsert Hudi |
| `lakehouse/jobs/explorer_hudi.py` | Vérification et démo : état des zones, timeline, requête incrémentale, time travel, upsert |
| `lakehouse/tests/test_nettoyage.py` | 11 tests (règles de nettoyage, scores, dédoublonnage, agrégats Gold) |
| `docker-compose.yml` | Services `minio`, `minio-init`, `spark-bronze`, `spark-silver`, `spark-gold` |

## Choix techniques (à savoir justifier)

- **Bronze en Parquet avec la valeur brute** : le message JSON est gardé tel quel (`valeur_brute`),
  avec topic, partition, offset et horodatage Kafka. On peut toujours reconstruire Silver depuis
  Bronze et retrouver le message d'origine d'une ligne. Partitionné par `date_ingestion`.
- **Checkpoints dans MinIO** : chaque job streaming mémorise ce qu'il a déjà traité. Après un arrêt
  ou un redémarrage, il reprend au bon endroit.
- **Silver en Hudi Copy-on-Write** : clé d'enregistrement `event_id` (identifiant stable calculé par
  le producteur), `precombine` = `ingested_at`. Si un message arrive deux fois (rejeu, `BOUCLE=true`),
  l'upsert garde une seule ligne, la plus récente. COW plutôt que MOR : lectures simples et rapides
  pour Spark SQL, MLlib et le dashboard, et un débit d'écriture modeste.
- **Partition `event_month`** (AAAA-MM) : une trentaine de partitions pour les deux jeux de données,
  ce qui évite des milliers de petits fichiers (une partition par jour en créerait environ 700).
- **Quarantaine** : une ligne qui ne respecte pas les règles (JSON illisible, champ obligatoire
  manquant, type inconnu, date invalide, quantité ou prix négatif) n'est pas perdue, elle est
  stockée avec sa raison.
- **`score_implicite`** ajouté en Silver : vue = 1, ajout au panier = 3, achat = 5. C'est le
  feedback implicite qu'ALS utilisera (partie 3).
- **Gold en upsert Hudi** : chaque calcul quotidien crée un commit, l'historique Hudi permet de
  comparer les indicateurs d'un jour à l'autre (time travel).

## Lancer sur Windows

Prérequis : **Docker Desktop** (moteur WSL 2) démarré. Prévoir au moins **6 Go de RAM** pour Docker
(Kafka, MinIO et deux jobs Spark). Si besoin, créer `C:\Users\<toi>\.wslconfig` avec :

```
[wsl2]
memory=8GB
```

puis `wsl --shutdown` et redémarrer Docker Desktop.

Dans PowerShell, à la racine du dépôt :

```powershell
cd C:\Users\hp\Documents\il08-reco-ecommerce
Copy-Item .env.example .env          # une seule fois
# placer events.csv (Retailrocket) et online_retail_II.xlsx (UCI) dans data\  (voir partie 1)

docker compose up -d --build         # la 1re construction télécharge les images et les jars (~1 Go)
docker compose ps                    # minio-init et kafka-init doivent être « Exited (0) »
```

Pour un premier test rapide, limiter les données dans `.env` : `LIMITE=20000` et `VITESSE=0`.

Suivre les jobs :

```powershell
docker compose logs -f spark-bronze  # « requête bronze_interactions démarrée ... »
docker compose logs -f spark-silver  # « lot N : X interactions upsertées dans Silver, Y en quarantaine »
```

Interfaces web :

| URL | Contenu |
|---|---|
| http://localhost:9001 | Console MinIO (minioadmin / minioadmin) : buckets bronze, silver, gold |
| http://localhost:4040 | Spark UI du job Bronze (onglet Structured Streaming) |
| http://localhost:4041 | Spark UI du job Silver |
| http://localhost:8090 | Kafka UI (partie 1) |

Calculer la zone Gold (le DAG Airflow de la partie 4 lancera la même commande chaque jour) :

```powershell
docker compose run --rm spark-gold
```

## Vérifier et faire la démo

```powershell
# état des trois zones, nombre de doublons dans Silver (doit être 0), top produits
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py etat

# timeline Hudi : un commit par lot écrit
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py commits
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py commits --table produits_populaires

# requête incrémentale et time travel (copier une valeur « fin du commit » affichée par « commits »)
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py incremental --depuis 20261208161403002
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py time-travel --instant 20261208161336233

# démonstration complète d'un upsert sur une petite table de démo (ne touche pas à Silver)
docker compose run --rm --no-deps spark-gold spark-submit jobs/explorer_hudi.py demo-upsert
```

**Preuve de non-duplication** : relancer le producteur sur les mêmes fichiers
(`docker compose up -d --force-recreate producteur`). Le nombre de messages double dans Bronze,
mais `etat` affiche toujours le même nombre de lignes dans Silver et `doublons : 0`.

Tests unitaires (Spark local, sans MinIO) :

```powershell
docker compose run --rm --no-deps spark-silver python3 -m pytest -q tests
```

Repartir de zéro (efface Kafka et le lac) : `docker compose down -v`.

## Pour les autres parties

- **Partie 3 (MLlib)** : lire Silver ou Gold avec `commun.lire_hudi(spark, commun.SILVER_INTERACTIONS)`
  ou `commun.lire_hudi(spark, commun.chemin_gold("scores_utilisateur_produit"))`, et écrire les
  résultats avec `commun.ecrire_hudi(df, commun.chemin_gold("recommandations_client"),
  "recommandations_client", cle="user_id", precombine="genere_le")`. L'image `il08-lakehouse`
  contient déjà tout le nécessaire.
- **Partie 4 (Airflow / Streamlit)** : le DAG peut lancer `docker compose run --rm spark-gold`
  (ou `spark-submit jobs/silver_vers_gold.py` dans un conteneur basé sur `il08-lakehouse`).
  Le dashboard lit les tables Gold dans MinIO (`s3://gold/...`, fichiers Parquet gérés par Hudi).
