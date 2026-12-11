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
| 1 | Sources de données et ingestion Kafka | Mohamed LOUHABI | `producteur/`, services `kafka`, `kafka-init`, `kafka-ui`, `producteur` | Terminé |
| 2 | Data Lake et Lakehouse Hudi | Maryam OUBLAL | `lakehouse/`, services `minio`, `minio-init` | En cours : MinIO et image Spark/Hudi prêts, job Kafka → Bronze → Silver à faire |
| 3 | Traitements Spark (SQL, DataFrames, MLlib) | à compléter | à venir | À faire |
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
├── producteur/               # partie 1 : rejeu des données vers Kafka
│   ├── producteur.py
│   ├── sources.py            # conversion vers le format commun + rejets
│   ├── verifier_flux.py      # consommateur de contrôle
│   ├── tests/
│   └── Dockerfile
└── lakehouse/                # partie 2 : image Spark 3.5 + Hudi + S3A + Kafka
    ├── jobs/commun.py        # session Spark, chemins des zones, schéma, fonctions Hudi
    ├── jobs/verifier_installation.py
    ├── conf/
    └── Dockerfile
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

---

## Partie 1 : sources et ingestion Kafka (Mohamed LOUHABI)

### Topics

| Topic | Partitions | Clé | Contenu |
|---|---|---|---|
| `interactions` | 3 | `user_id` | interactions valides au format commun |
| `interactions_rejets` | 1 | aucune | lignes invalides avec la raison du rejet |

Les topics sont créés par `kafka-init` (création automatique désactivée), rétention 7 jours. La clé `user_id`
garde tous les événements d'un client dans la même partition, donc dans l'ordre.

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
| `ingested_at` | heure d'envoi par le producteur |

Retailrocket contient des lignes identiques : elles donnent le même `event_id` et sont fusionnées par l'upsert Hudi.

Lignes rejetées (topic `interactions_rejets`) : client absent, facture annulée (numéro commençant par `C`),
quantité ou prix négatif ou nul, identifiant manquant, date illisible.

### Rejeu du flux

Chaque fichier est trié par date puis rejoué dans son propre thread. L'écart entre deux événements d'origine est
divisé par `VITESSE`. Le producteur utilise `acks=all` et l'idempotence.

| Variable | Défaut | Rôle |
|---|---|---|
| `SOURCES` | `retailrocket,online_retail` | sources à rejouer |
| `VITESSE` | `3600` | accélération du temps, `0` = sans attente |
| `PAUSE_MAX` | `2` | attente maximale entre deux messages (s) |
| `DEBIT_MAX` | `500` | messages par seconde et par source, `0` = sans limite |
| `LIMITE` | `0` | lignes lues par fichier, `0` = tout |
| `BOUCLE` | `false` | recommence le fichier une fois terminé |

### Vérifier

```bash
docker compose logs -f producteur
docker compose run --rm --no-deps producteur python verifier_flux.py --topic interactions --debut --nombre 20
docker compose run --rm --no-deps producteur python verifier_flux.py --topic interactions_rejets --debut --nombre 5
python -m pytest producteur/tests          # tests unitaires
```

---

## Partie 2 : Data Lake et Lakehouse Hudi (Maryam OUBLAL)

### Ce qui est en place

- **MinIO** (stockage S3) avec trois buckets créés par `minio-init` : `bronze`, `silver`, `gold`.
- **Image Spark** `lakehouse/` : Spark 3.5.10, Apache Hudi 1.0.2, connecteur S3A (hadoop-aws 3.3.4) et
  connecteur Kafka, tous intégrés à l'image (aucun téléchargement au lancement).
- **`jobs/commun.py`** partagé par tous les jobs Spark :
  - `session()` : session Spark configurée pour MinIO et Hudi ;
  - chemins des zones : `BRONZE_INTERACTIONS`, `SILVER_INTERACTIONS`, `chemin_gold(table)` ;
  - `SCHEMA_INTERACTION` : schéma des messages Kafka, identique au format de la partie 1 ;
  - `SCORES_IMPLICITES` : poids pour ALS (vue 1, panier 3, achat 5) ;
  - `ecrire_hudi()` / `lire_hudi()` : écriture en upsert et lecture des tables Hudi (Copy-on-Write).

| Zone | Emplacement | Contenu prévu |
|---|---|---|
| Bronze | `s3a://bronze/interactions` | messages Kafka bruts |
| Silver | `s3a://silver/interactions` | table Hudi nettoyée, upsert sur `event_id` |
| Gold | `s3a://gold/<table>` | recommandations, règles d'association, produits populaires |

### Vérifier l'installation

```bash
docker compose up -d minio minio-init
docker build -t il08-lakehouse lakehouse
docker run --rm --network il08-reco-ecommerce_default il08-lakehouse
```

Le job écrit une petite table Hudi, fait un upsert, la relit et affiche `OK : MinIO + Hudi fonctionnent`.

### Reste à faire

- job Structured Streaming : topic `interactions` → Bronze → Silver (upsert Hudi), avec checkpoint dans MinIO ;
- ajouter ce job comme service du `docker-compose.yml` (image `lakehouse/`) pour qu'il démarre avec la plateforme.

---

## Partie 3 : traitements Spark (à venir)

Produits populaires (Spark SQL), recommandations ALS (top 10 par client), règles FPGrowth, écriture dans la zone
Gold avec `commun.ecrire_hudi()`.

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
