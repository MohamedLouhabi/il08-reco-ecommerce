# IL-08 · Recommandation de produits e-commerce

Projet Big Data, filière IL, groupe de 4 étudiants. Un site marchand veut suggérer des produits pertinents : on
exploite l'historique de navigation et d'achat pour produire des recommandations par client et des règles
« souvent achetés ensemble ».

Chaîne de données (architecture commune imposée) :

```
Sources (Retailrocket, Online Retail II)
   │  producteur Python
   ▼
Kafka : topic interactions ──► Data Lake MinIO : zone Bronze (brut)
                                   │  Spark Structured Streaming
                                   ▼
                     Lakehouse Hudi : zone Silver (nettoyé, upsert)
                                   │  Spark SQL + MLlib (ALS, FPGrowth)
                                   ▼
                     Lakehouse Hudi : zone Gold (recommandations, règles, popularité)
                                   │
                                   ▼
                          Tableau de bord Streamlit

Orchestration : Airflow (DAG quotidien)  ·  Déploiement : un seul docker-compose.yml
```

## Répartition du travail

Répartition conseillée par le professeur (une couche par étudiant ; Docker Compose et l'intégration finale sont
faits ensemble).

| Étudiant | Partie | Membre | Dossier | État |
|---|---|---|---|---|
| 1 | Sources de données et ingestion Kafka | Mohamed LOUHABI | `producteur/`, services `zookeeper`, `kafka`, `kafka-init`, `kafka-ui`, `producteur-retailrocket`, `producteur-online-retail` | Terminé |
| 2 | Data Lake et Lakehouse Hudi | Maryam OUBLAL | `lakehouse/`, services `minio`, `minio-init`, `spark-bronze`, `spark-silver`, `spark-gold` | Terminé : Kafka → Bronze → Silver (Hudi) → Gold |
| 3 | Traitements Spark (SQL, DataFrames, MLlib) | Marouane DAGANA | `traitements/`, service `spark-traitements` | Terminé : produits populaires, ALS, FPGrowth → Gold |
| 4 | Orchestration Airflow et tableau de bord | à compléter | à venir | À faire |

Règles de travail en groupe :

- un seul dépôt Git ; chaque membre pousse avec **son propre compte** (la contribution est notée) ;
- chacun travaille sur sa branche (`partie2-lakehouse`, `partie3-spark`...) puis ouvre une pull request vers `main` ;
- tous les services sont ajoutés au même `docker-compose.yml` ;
- les données et le fichier `.env` ne sont jamais poussés.

## Arborescence

```
il08-reco-ecommerce/
├── docker-compose.yml        # toute la plateforme
├── .env.example              # variables à copier dans .env
├── data/                     # jeux de données (non versionnés, voir plus bas)
├── producteur/               # partie 1 : rejeu des données vers Kafka (kafka-python)
│   ├── producteur.py         # un producer par source (variable SOURCE)
│   ├── sources.py            # conversion vers le format commun + rejets
│   ├── verifier_flux.py      # consumer de contrôle
│   ├── tests/
│   └── Dockerfile
├── lakehouse/                # partie 2 : image Spark 3.5 + Hudi + S3A + Kafka
│   ├── jobs/commun.py              # session Spark, chemins des zones, schéma, fonctions Hudi
│   ├── jobs/kafka_vers_bronze.py   # Structured Streaming : topics Kafka -> Bronze
│   ├── jobs/bronze_vers_silver.py  # nettoyage, quarantaine, upsert Hudi -> Silver
│   ├── jobs/silver_vers_gold.py    # tables Gold d'entrée du ML (scores, paniers)
│   ├── jobs/explorer_hudi.py       # démo : état, timeline, incrémental, time travel
│   ├── jobs/verifier_installation.py
│   ├── tests/                      # tests unitaires du nettoyage et de Gold
│   ├── GUIDE_PARTIE2.md            # guide détaillé de la partie 2
│   ├── conf/
│   └── Dockerfile
└── traitements/              # partie 3 : Spark SQL + MLlib, écriture de la zone Gold
    ├── jobs/lancer_traitements.py   # point d'entrée (étapes populaires, als, fpgrowth)
    ├── jobs/donnees.py              # lecture Silver (ou Kafka) + nettoyage commun
    ├── jobs/produits_populaires.py  # Spark SQL
    ├── jobs/recommandations_als.py  # MLlib ALS + évaluation
    ├── jobs/regles_association.py   # MLlib FPGrowth
    ├── jobs/verifier_gold.py        # affichage des tables Gold
    ├── tests/                       # tests unitaires (jeu synthétique)
    └── Dockerfile                   # image lakehouse + numpy (requis par pyspark.ml)
```

## Démarrage

1. Copier la configuration : `cp .env.example .env`
2. Télécharger les données dans `data/` :

   | Jeu | Lien | Fichier |
   |---|---|---|
   | Retailrocket | https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset | `events.csv` |
   | Online Retail II (UCI) | https://archive.ics.uci.edu/dataset/502/online+retail+ii | `online_retail_II.xlsx` (ou converti en `online_retail_II.csv`, plus rapide) |

3. Lancer la plateforme :

   ```bash
   docker compose up -d --build
   ```

| Service | Adresse | Partie |
|---|---|---|
| Kafka (depuis la machine) | `localhost:9092` | 1 |
| Kafka (depuis un conteneur) | `kafka:29092` | 1 |
| Kafka UI | http://localhost:8090 | 1 |
| MinIO API S3 | `http://minio:9000` (conteneurs), `localhost:9000` | 2 |
| MinIO console | http://localhost:9001 (identifiants du `.env`) | 2 |
| Spark UI du job Bronze | http://localhost:4040 | 2 |
| Spark UI du job Silver | http://localhost:4041 | 2 |

---

## Partie 1 : sources et ingestion Kafka (Mohamed LOUHABI)

### Services

Même installation que dans le cours (chapitre 10) : ZooKeeper, un broker `cp-kafka` 7.5.0 et Kafka UI.
Comme dans l'exemple « Kafka comme couche d'ingestion multi-sources », chaque source a **son propre producer** :
`producteur-retailrocket` et `producteur-online-retail` lancent le même script `producteur.py` avec une variable
`SOURCE` différente. Les deux écrivent dans le même topic `interactions`.

### Topics

Créés par `kafka-init` avec la commande du cours (`kafka-topics --create ... --partitions 3 --replication-factor 1`) ;
la création automatique est désactivée. Rétention : 7 jours.

| Topic | Partitions | Clé | Contenu |
|---|---|---|---|
| `interactions` | 3 | `user_id` | interactions valides au format commun |
| `interactions_rejets` | 1 | source | lignes invalides avec la raison du rejet |

La clé `user_id` envoie tous les événements d'un client dans la même partition : leur ordre (offsets) est conservé.

### Format d'un message (`interactions`)

```json
{
  "event_id": "5b0d8c7f0d3e4a1c9e2f7a61",
  "source": "retailrocket",
  "event_type": "addtocart",
  "user_id": "rr_257597",
  "item_id": "rr_355908",
  "event_time": "2015-06-02T05:02:12Z",
  "order_id": null,
  "quantity": 1,
  "price": null,
  "country": null,
  "ingested_at": "2026-12-01T18:30:04Z"
}
```

| Champ | Description |
|---|---|
| `event_id` | hash de la ligne d'origine : la même ligne donne toujours le même id (clé d'upsert Hudi) |
| `source` | `retailrocket` ou `online_retail` |
| `event_type` | `view`, `addtocart` ou `purchase` (`transaction` de Retailrocket devient `purchase`) |
| `user_id`, `item_id` | préfixés `rr_` ou `or_` pour éviter les collisions entre les deux jeux |
| `event_time` | date de l'événement d'origine (UTC, ISO 8601) |
| `order_id` | transaction Retailrocket ou facture Online Retail, achats seulement |
| `quantity`, `price`, `country` | renseignés pour Online Retail II, `1` / `null` / `null` pour Retailrocket |
| `ingested_at` | heure d'envoi par le producer |

Retailrocket contient des lignes identiques : elles donnent le même `event_id` et sont fusionnées par l'upsert Hudi.

Lignes rejetées (topic `interactions_rejets`) : client absent, facture annulée (numéro commençant par `C`),
quantité ou prix négatif ou nul, identifiant manquant, date illisible.

### Rejeu du flux

Le producer (`KafkaProducer` de kafka-python, `acks="all"`) lit le fichier trié par date et envoie les lignes une
par une. Entre deux messages il attend l'écart réel entre les deux événements divisé par `VITESSE`
(au plus `PAUSE_MAX` secondes), ce qui imite un flux réel.

| Variable | Défaut | Rôle |
|---|---|---|
| `VITESSE` | `3600` | accélération du temps, `0` = sans attente |
| `PAUSE_MAX` | `2` | attente maximale entre deux messages (s) |
| `LIMITE` | `0` | lignes lues par fichier, `0` = tout |

### Vérifier

```bash
docker compose logs -f producteur-retailrocket
# commandes du cours, dans le conteneur kafka
docker exec -it kafka kafka-topics --describe --bootstrap-server kafka:29092
docker exec -it kafka kafka-console-consumer --topic interactions --from-beginning --bootstrap-server kafka:29092
# consumer Python (partition, offset, clé de chaque message)
docker compose run --rm --no-deps producteur-retailrocket python verifier_flux.py --bootstrap kafka:29092 --topic interactions --debut --nombre 20
python -m pytest producteur/tests          # tests unitaires
```

Kafka UI : http://localhost:8090 → Topics → `interactions` → Messages.

---

## Partie 2 : Data Lake et Lakehouse Hudi (Maryam OUBLAL)

Le flux du topic `interactions` est rangé dans le lac MinIO en trois zones. Guide détaillé :
[`lakehouse/GUIDE_PARTIE2.md`](lakehouse/GUIDE_PARTIE2.md).

```
Kafka « interactions » --(Structured Streaming)--> BRONZE  s3a://bronze/interactions
                                                   Parquet : message JSON brut + métadonnées Kafka
                       --(Structured Streaming, foreachBatch + upsert Hudi)--> SILVER  s3a://silver/interactions
                                                   table Hudi COW, clé event_id, partition event_month
                                                   lignes invalides -> s3a://silver/_quarantaine
                       --(job batch, lancé par Airflow)--> GOLD  s3a://gold/<table>
```

### Services

| Service | Job | Démarrage |
|---|---|---|
| `minio`, `minio-init` | stockage S3, création des buckets `bronze`, `silver`, `gold` | `up` |
| `spark-bronze` | `kafka_vers_bronze.py` : topics `interactions` et `interactions_rejets` → Bronze, toutes les 30 s | `up` (streaming continu) |
| `spark-silver` | `bronze_vers_silver.py` : nettoyage, quarantaine, dédoublonnage, upsert Hudi → Silver, toutes les minutes | `up` (streaming continu) |
| `spark-gold` | `silver_vers_gold.py` : `scores_utilisateur_produit` (entrée ALS) et `paniers` (entrée FPGrowth) | à la demande ou Airflow (profil `batch`) |

Toutes les images Spark partagent `lakehouse/` : Spark 3.5.10, Apache Hudi 1.0.2, connecteur S3A et connecteur Kafka.
`jobs/commun.py` regroupe la session Spark, les chemins des zones, le schéma du topic (`SCHEMA_INTERACTION`), les
scores implicites (vue 1, panier 3, achat 5) et les fonctions `ecrire_hudi()` / `lire_hudi()`.

### Choix techniques

- **Bronze en Parquet** : la valeur JSON du message est gardée telle quelle (colonne `valeur_brute`) avec le topic,
  la partition, l'offset et l'horodatage Kafka. Silver peut toujours être reconstruite depuis Bronze.
- **Checkpoints dans MinIO** : après un arrêt, chaque job streaming reprend là où il s'était arrêté.
- **Silver en Hudi Copy-on-Write** : clé `event_id`, precombine `ingested_at`. Un message reçu deux fois donne une
  seule ligne (upsert). Partition par mois (`event_month`) pour éviter les petits fichiers.
- **Quarantaine** : une ligne invalide n'est pas perdue, elle est stockée avec la raison du rejet.
- **Gold en upsert Hudi** : chaque calcul crée un commit ; la timeline Hudi permet le time travel.

### Lancer et vérifier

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

## Partie 3 : traitements Spark (Marouane DAGANA)

Job batch `traitements/jobs/lancer_traitements.py` (service `spark-traitements`), exécuté dans une image
construite à partir de l'image Spark de la partie 2. Il lit les interactions une seule fois, puis enchaîne trois
étapes qui écrivent chacune dans la zone Gold avec `commun.ecrire_hudi()`. Aucun fichier des parties 1 et 2 n'est
modifié : le job réutilise tel quel `lakehouse/jobs/commun.py`.

### Données d'entrée

| `SOURCE_INTERACTIONS` | Lecture |
|---|---|
| `auto` (défaut) | table Silver `s3a://silver/interactions` si elle existe, sinon tout le topic Kafka `interactions` |
| `silver` | table Hudi Silver (partie 2) |
| `kafka` | topic `interactions` relu du début à la fin (batch) : permet de tester sans la Silver |
| `fichier:<chemin>` | fichier JSON lignes au format du topic (tests, démonstration hors ligne) |

Quelle que soit la source, `donnees.nettoyer()` applique le même contrat : types (`event_time` en timestamp),
événements `view` / `addtocart` / `purchase` uniquement, identifiants obligatoires, dédoublonnage sur
`event_id`, ajout du score implicite (`commun.SCORES_IMPLICITES`).

### Étapes et tables Gold

| Étape | Technique | Table Gold (`s3a://gold/...`) | Clé | Contenu |
|---|---|---|---|---|
| `populaires` | Spark SQL | `produits_populaires` | `item_id` | vues, paniers, achats, clients, quantité, CA, taux de conversion, score, `rang`, `rang_source`, `rang_tendance` (7 derniers jours) |
| | Spark SQL | `activite_quotidienne` | `cle` (source + jour) | événements, clients, produits, commandes, CA par jour |
| `als` | MLlib ALS (implicite) | `recommandations_client` | `user_id` | top 10 `[(rang, item_id, score)]`, produits déjà achetés exclus |
| `fpgrowth` | MLlib FPGrowth | `regles_association` | `regle_id` | antécédent ⇒ conséquent, support, confiance, lift |
| | | `produits_associes` | `item_id` | 10 produits « souvent achetés avec » |
| `als`, `fpgrowth` | | `metriques_modeles` | `run_id` | paramètres et métriques de chaque entraînement |

Choix principaux :

- **ALS** : note implicite = `log(1 + somme des poids)` du couple (client, produit). Un modèle est entraîné **par
  source**, parce que les catalogues sont disjoints : un modèle unique pourrait proposer un produit Online Retail
  à un client Retailrocket. Les clients avec moins de 2 produits et les produits avec moins de 2 clients sont
  écartés (`ALS_MIN_PRODUITS_CLIENT`, `ALS_MIN_CLIENTS_PRODUIT`).
- **Évaluation ALS** (`ALS_EVALUER=true`) : découpage 80/20, puis precision@10, recall@10, NDCG@10 et MAP@10 sur
  2000 clients, comparés à la référence « produits les plus populaires ». Les résultats sont dans
  `metriques_modeles`.
- **FPGrowth** : un panier = les produits distincts d'une commande (`order_id`). Support minimal 1 % pour Online
  Retail et 0,05 % pour Retailrocket, dont les paniers sont rares (`FP_SUPPORT_MIN_<SOURCE>`), avec au moins 3 paniers
  par règle (`FP_MIN_PANIERS`) et une confiance minimale de 20 %. Les tables de règles sont réécrites en entier (`insert_overwrite_table`), si bien qu'une règle
  qui n'est plus fréquente disparaît.
- Les recommandations sont mises à jour en upsert sur `user_id` : chaque client garde sa dernière liste.

### Lancer

```bash
docker compose up -d                                        # plateforme + producteur (partie 1)
docker compose run --rm --build spark-traitements           # toutes les étapes (--build après une modification du code)
docker compose run --rm spark-traitements populaires als    # étapes choisies
docker compose run --rm spark-traitements --source kafka    # forcer la lecture de Kafka
docker compose run --rm --entrypoint spark-submit spark-traitements \
    traitements/jobs/verifier_gold.py --client or_12346 --produit or_85123A   # contrôle des tables Gold
docker run --rm --entrypoint python3 il08-traitements \
    -m unittest discover -s traitements/tests -v            # tests (jeu synthétique, sans Kafka ni MinIO)
```

Le service a le profil `traitements` : il ne démarre pas avec `docker compose up` mais à la demande (ou depuis
le DAG Airflow de la partie 4). Le code de sortie vaut 1 en cas d'échec.

Image : `traitements/Dockerfile` part de l'image `lakehouse/` de la partie 2, sans la modifier, et y ajoute
`numpy`, dont `pyspark.ml` (ALS, FPGrowth) a besoin et qui manque dans l'image de base. Le service `lakehouse-image`
sert seulement à construire cette image de base pour Compose : au `up`, il s'arrête aussitôt.

| Variable | Défaut | Rôle |
|---|---|---|
| `SPARK_DRIVER_MEMORY` | `3g` | mémoire du job Spark |
| `ALS_RANG`, `ALS_ITERATIONS`, `ALS_REGULARISATION`, `ALS_ALPHA` | `20`, `10`, `0.1`, `10` | hyperparamètres ALS |
| `ALS_TOP_K` | `10` | recommandations par client |
| `ALS_EXCLURE` | `achats` | `achats`, `tout` (vus ou achetés) ou `rien` |
| `FP_CONFIANCE_MIN`, `FP_LIFT_MIN`, `FP_REGLES_MAX`, `FP_MIN_PANIERS` | `0.2`, `1.0`, `5000`, `3` | filtres des règles |
| `POP_JOURS_TENDANCE` | `7` | fenêtre du score de tendance |

## Partie 4 : Airflow et tableau de bord (à venir)

DAG quotidien `reco_quotidien` (contrôle qualité, produits populaires, réentraînement ALS et FPGrowth) et
application Streamlit connectée à la zone Gold.

## Livrables

| Livrable | Échéance |
|---|---|
| Cahier des charges (PDF) | début du projet |
| Code source (ce dépôt) | dernière séance de TP |
| Rapport final (PDF) | dernière séance de TP |
| Support de présentation | dernière séance de TP |
