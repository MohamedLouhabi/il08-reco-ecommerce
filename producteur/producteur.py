# -*- coding: utf-8 -*-
"""Producer Kafka (partie 1) : rejoue UNE source de données vers le topic « interactions ».

Comme dans le cours (Kafka comme couche d'ingestion multi-sources), chaque source a son propre
producer : le docker-compose lance ce script deux fois, une fois avec SOURCE=retailrocket et une
fois avec SOURCE=online_retail.
"""
import json
import os
import time
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

import sources

# ---------------------------------------------------------------- configuration
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SOURCE = os.environ.get("SOURCE", "retailrocket")              # retailrocket ou online_retail
TOPIC = os.environ.get("TOPIC_INTERACTIONS", "interactions")
TOPIC_REJETS = os.environ.get("TOPIC_REJETS", "interactions_rejets")
DATA_DIR = os.environ.get("DATA_DIR", "data")
VITESSE = float(os.environ.get("VITESSE", "3600"))   # 3600 = 1 heure d'historique rejouée en 1 seconde
PAUSE_MAX = float(os.environ.get("PAUSE_MAX", "2"))  # attente maximale entre deux messages (secondes)
LIMITE = int(os.environ.get("LIMITE", "0")) or None  # nombre de lignes lues (None = tout le fichier)

erreurs = 0


def erreur_envoi(exception):
    """Appelée par kafka-python si un message n'a pas pu être écrit dans Kafka."""
    global erreurs
    erreurs += 1
    print("Erreur d'envoi :", exception)


def connecter():
    """Connexion à Kafka. Le broker peut mettre quelques secondes à démarrer : on réessaie."""
    for essai in range(30):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                # la clé et la valeur sont envoyées en octets : on les sérialise
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v, default=str, ensure_ascii=False).encode("utf-8"),
                acks="all",     # le leader attend que les réplicas aient bien écrit le message
                retries=5,      # en cas d'erreur réseau, le message est renvoyé
            )
        except NoBrokersAvailable:
            print("Kafka pas encore prêt, nouvel essai dans 2 s...")
            time.sleep(2)
    raise SystemExit("Impossible de joindre Kafka sur " + BOOTSTRAP)


def main():
    chemin = sources.trouver_fichier(DATA_DIR, sources.FICHIERS[SOURCE])
    if chemin is None:
        print("Aucun fichier pour la source", SOURCE, "dans", DATA_DIR, ": rien à envoyer.")
        return

    producer = connecter()
    print("Producer Kafka démarré : source =", SOURCE, "| fichier =", chemin, "| topic =", TOPIC)

    envoyes, rejets = 0, 0
    date_precedente = None
    try:
        for ligne, (message, raison) in sources.LECTEURS[SOURCE](chemin, LIMITE):

            # 1) ligne invalide : elle part dans le topic des rejets avec la raison
            if message is None:
                rejet = {"source": SOURCE, "raison": raison, "ligne": ligne, "ingested_at": sources.maintenant()}
                producer.send(TOPIC_REJETS, key=SOURCE, value=rejet).add_errback(erreur_envoi)
                rejets += 1
                continue

            # 2) on respecte le rythme réel des événements, accéléré VITESSE fois
            date = datetime.fromisoformat(message["event_time"].replace("Z", "+00:00"))
            if date_precedente is not None and VITESSE > 0:
                attente = (date - date_precedente).total_seconds() / VITESSE
                time.sleep(min(max(attente, 0), PAUSE_MAX))
            date_precedente = date

            # 3) envoi dans le topic, avec user_id comme clé (même client -> même partition)
            message["ingested_at"] = sources.maintenant()
            producer.send(TOPIC, key=message["user_id"], value=message).add_errback(erreur_envoi)
            envoyes += 1

            if envoyes % 1000 == 0:
                print("Messages envoyés :", envoyes, "| rejets :", rejets, "| dernier :", message)
    except KeyboardInterrupt:
        print("Arrêt demandé.")
    finally:
        producer.flush()    # attend que tous les messages en attente soient écrits dans Kafka
        producer.close()
        print("Terminé :", envoyes, "messages envoyés,", rejets, "rejets,", erreurs, "erreurs")


if __name__ == "__main__":
    main()
