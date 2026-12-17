# Partie 1 : sources et ingestion Kafka (Mohamed LOUHABI)

## Services

Même installation que dans le cours (chapitre 10) : ZooKeeper, un broker `cp-kafka` 7.5.0 et Kafka UI.
Comme dans l'exemple « Kafka comme couche d'ingestion multi-sources », chaque source a **son propre producer** :
`producteur-retailrocket` et `producteur-online-retail` lancent le même script `producteur.py` avec une variable
`SOURCE` différente. Les deux écrivent dans le même topic `interactions`.

## Topics

Créés par `kafka-init` avec la commande du cours (`kafka-topics --create ... --partitions 3 --replication-factor 1`) ;
la création automatique est désactivée. Rétention : 7 jours.

| Topic | Partitions | Clé | Contenu |
|---|---|---|---|
| `interactions` | 3 | `user_id` | interactions valides au format commun |
| `interactions_rejets` | 1 | source | lignes invalides avec la raison du rejet |

La clé `user_id` envoie tous les événements d'un client dans la même partition : leur ordre (offsets) est conservé.

## Format d'un message (`interactions`)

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

## Rejeu du flux

Le producer (`KafkaProducer` de kafka-python, `acks="all"`) lit le fichier trié par date et envoie les lignes une
par une. Entre deux messages il attend l'écart réel entre les deux événements divisé par `VITESSE`
(au plus `PAUSE_MAX` secondes), ce qui imite un flux réel.

| Variable | Défaut | Rôle |
|---|---|---|
| `VITESSE` | `3600` | accélération du temps, `0` = sans attente |
| `PAUSE_MAX` | `2` | attente maximale entre deux messages (s) |
| `LIMITE` | `0` | lignes lues par fichier, `0` = tout |

## Vérifier

```bash
docker compose logs -f producteur-retailrocket
# commandes du cours, dans le conteneur kafka
docker exec -it kafka kafka-topics --describe --bootstrap-server kafka:29092
docker exec -it kafka kafka-console-consumer --topic interactions --from-beginning --bootstrap-server kafka:29092
```

Kafka UI : http://localhost:8090 → Topics → `interactions` → Messages. Chaque message porte sa clé (`user_id`),
sa partition et son offset : les événements d'un même client restent dans la même partition.

![Messages du topic interactions dans Kafka UI](images/kafka-ui-messages.png)

---

[← Retour au README](../README.md)
