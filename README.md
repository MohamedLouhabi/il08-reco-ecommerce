<div align="center">

# 🛒 IL-08 · Recommandation de produits e-commerce

**Plateforme Big Data de bout en bout : ingestion temps réel, Lakehouse et recommandations personnalisées**

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-7.5-231F20?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Apache Hudi](https://img.shields.io/badge/Apache%20Hudi-1.0-2E86C1)
![MinIO](https://img.shields.io/badge/MinIO-S3-C72E49?logo=minio&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-dashboard-FF4B4B?logo=streamlit&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

</div>

Projet Big Data (filière IL) encadré par Dr. Yassine OUKDACH. À partir de l'historique de navigation et d'achat,
la plateforme produit des **recommandations par client** (ALS) et des règles **« souvent achetés ensemble »**
(FPGrowth).

## Architecture

![Architecture de la plateforme](docs/images/architecture.png)

## Aperçu

<table>
  <tr>
    <td width="50%"><img src="docs/images/dashboard-recommandations.png" alt="Recommandations par client"><br><sub>Recommandations ALS par client</sub></td>
    <td width="50%"><img src="docs/images/dashboard-paniers.png" alt="Paniers fréquents"><br><sub>Règles FPGrowth « souvent achetés ensemble »</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/images/airflow-graph.png" alt="DAG Airflow"><br><sub>DAG Airflow <code>reco_quotidien</code></sub></td>
    <td width="50%"><img src="docs/images/kafka-ui-topics.png" alt="Topics Kafka"><br><sub>Topics Kafka dans Kafka UI</sub></td>
  </tr>
</table>

## Équipe

| Partie | Membre | Documentation |
|---|---|---|
| 1. Sources et ingestion Kafka | Mohamed LOUHABI | [docs/partie1_kafka.md](docs/partie1_kafka.md) |
| 2. Data Lake et Lakehouse Hudi | Maryam OUBLAL | [docs/partie2_lakehouse.md](docs/partie2_lakehouse.md) |
| 3. Traitements Spark (SQL, MLlib) | Marouane DAGANA | [docs/partie3_traitements.md](docs/partie3_traitements.md) |
| 4. Orchestration Airflow et tableau de bord | Mohamed LOUHABI | [docs/partie4_airflow_dashboard.md](docs/partie4_airflow_dashboard.md) |

## Démarrage

1. Copier la configuration : `cp .env.example .env`
2. Placer les données dans `data/` :
   [Retailrocket](https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset) (`events.csv`) et
   [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (`online_retail_II.xlsx` ou `.csv`)
3. Lancer la plateforme :

```bash
docker compose up -d --build
```

| Interface | Adresse |
|---|---|
| Kafka UI | http://localhost:8090 |
| MinIO | http://localhost:9001 |
| Airflow | http://localhost:8088 |
| Tableau de bord | http://localhost:8501 |
