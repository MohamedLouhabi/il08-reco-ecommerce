# Partie 3 : traitements Spark (Marouane DAGANA)

Job batch `traitements/jobs/lancer_traitements.py` (service `spark-traitements`), exécuté dans une image
construite à partir de l'image Spark de la partie 2. Il lit les interactions une seule fois, puis enchaîne trois
étapes qui écrivent chacune dans la zone Gold avec `commun.ecrire_hudi()`. Aucun fichier des parties 1 et 2 n'est
modifié : le job réutilise tel quel `lakehouse/jobs/commun.py`.

## Données d'entrée

| `SOURCE_INTERACTIONS` | Lecture |
|---|---|
| `auto` (défaut) | table Silver `s3a://silver/interactions` si elle existe, sinon tout le topic Kafka `interactions` |
| `silver` | table Hudi Silver (partie 2) |
| `kafka` | topic `interactions` relu du début à la fin (batch) : permet de tester sans la Silver |
| `fichier:<chemin>` | fichier JSON lignes au format du topic (tests, démonstration hors ligne) |

Quelle que soit la source, `donnees.nettoyer()` applique le même contrat : types (`event_time` en timestamp),
événements `view` / `addtocart` / `purchase` uniquement, identifiants obligatoires, dédoublonnage sur
`event_id`, ajout du score implicite (`commun.SCORES_IMPLICITES`).

## Étapes et tables Gold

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

## Lancer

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

---

[← Retour au README](../README.md)
