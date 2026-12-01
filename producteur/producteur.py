# -*- coding: utf-8 -*-
"""Producteur Kafka : rejoue Retailrocket et Online Retail II comme un flux réel.

Chaque source tourne dans son propre thread et suit sa propre horloge : l'écart entre deux
événements d'origine est divisé par VITESSE avant d'être attendu. DEBIT_MAX plafonne le nombre
de messages par seconde et par source.
"""
import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from datetime import datetime

from confluent_kafka import Producer

import sources

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(threadName)s %(message)s")
log = logging.getLogger("producteur")

arret = threading.Event()


class Compteurs:
    def __init__(self):
        self.verrou = threading.Lock()
        self.valeurs = {}

    def ajouter(self, cle, n=1):
        with self.verrou:
            self.valeurs[cle] = self.valeurs.get(cle, 0) + n

    def copie(self):
        with self.verrou:
            return dict(self.valeurs)


compteurs = Compteurs()


def accuse_reception(err, msg):
    if err is not None:
        compteurs.ajouter("erreurs_livraison")
        log.error("échec de livraison sur %s : %s", msg.topic(), err)
    else:
        compteurs.ajouter("livres_" + msg.topic())


def creer_producteur(bootstrap):
    return Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "il08-producteur",
        "acks": "all",
        "enable.idempotence": True,     # pas de doublon si le producteur renvoie après une erreur réseau
        "compression.type": "lz4",
        "linger.ms": 20,                # regroupe les messages par petits lots
        "batch.num.messages": 1000,
    })


def envoyer(producteur, topic, cle, valeur):
    while True:
        try:
            producteur.produce(topic, key=cle, value=valeur, on_delivery=accuse_reception)
            producteur.poll(0)
            return
        except BufferError:
            # file d'attente locale pleine : on laisse partir des messages puis on réessaie
            producteur.poll(0.5)


def rejouer(nom, producteur, args):
    chemin = sources.trouver_fichier(args.data_dir, sources.FICHIERS[nom])
    if chemin is None:
        log.warning("[%s] aucun fichier trouvé dans %s (attendu : %s), source ignorée",
                    nom, args.data_dir, ", ".join(sources.FICHIERS[nom]))
        return
    tour = 0
    while not arret.is_set():
        tour += 1
        log.info("[%s] lecture de %s (tour %d)", nom, chemin, tour)
        debut_reel = time.monotonic()
        debut_histo = None
        envoyes = 0
        fenetre, n_fenetre = time.monotonic(), 0
        for brut, (message, raison) in sources.LECTEURS[nom](chemin, args.limite):
            if arret.is_set():
                break
            if message is None:
                rejet = {"source": nom, "raison": raison, "ligne": brut, "ingested_at": sources.maintenant()}
                envoyer(producteur, args.topic_rejets, None, json.dumps(rejet, default=str, ensure_ascii=False))
                compteurs.ajouter("rejets_" + nom)
                continue

            # attente proportionnelle à l'écart réel entre les événements
            t = datetime.fromisoformat(message["event_time"].replace("Z", "+00:00")).timestamp()
            if debut_histo is None:
                debut_histo = t
            if args.vitesse > 0:
                cible = (t - debut_histo) / args.vitesse
                retard = cible - (time.monotonic() - debut_reel)
                if retard > 0:
                    # coupe les longues pauses (nuits, week-ends) pour que la démo ne s'endorme pas
                    if retard > args.pause_max:
                        debut_reel -= retard - args.pause_max
                        retard = args.pause_max
                    if arret.wait(retard):
                        break

            # plafond de débit
            if args.debit_max > 0:
                n_fenetre += 1
                if n_fenetre >= args.debit_max:
                    reste = 1 - (time.monotonic() - fenetre)
                    if reste > 0 and arret.wait(reste):
                        break
                    fenetre, n_fenetre = time.monotonic(), 0

            message["ingested_at"] = sources.maintenant()
            envoyer(producteur, args.topic, message["user_id"],
                    json.dumps(message, ensure_ascii=False))
            compteurs.ajouter("envoyes_" + nom)
            envoyes += 1
        log.info("[%s] fin du tour %d : %d messages envoyés", nom, tour, envoyes)
        if not args.boucle:
            return


def afficher_stats(intervalle):
    precedent = {}
    while not arret.wait(intervalle):
        actuel = compteurs.copie()
        debits = {k: (v - precedent.get(k, 0)) / intervalle for k, v in actuel.items() if k.startswith("envoyes_")}
        log.info("stats %s | débit/s %s", actuel, {k: round(v, 1) for k, v in debits.items()})
        precedent = actuel


def options(argv=None):
    env = os.environ.get
    p = argparse.ArgumentParser(description="Rejoue les jeux de données e-commerce vers Kafka.")
    p.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=env("TOPIC_INTERACTIONS", "interactions"))
    p.add_argument("--topic-rejets", default=env("TOPIC_REJETS", "interactions_rejets"))
    p.add_argument("--sources", default=env("SOURCES", "retailrocket,online_retail"),
                   help="liste séparée par des virgules : retailrocket, online_retail")
    p.add_argument("--data-dir", default=env("DATA_DIR", "data"))
    p.add_argument("--vitesse", type=float, default=float(env("VITESSE", "3600")),
                   help="facteur d'accélération du temps (0 = aussi vite que possible)")
    p.add_argument("--pause-max", type=float, default=float(env("PAUSE_MAX", "2")),
                   help="attente maximale en secondes entre deux messages")
    p.add_argument("--debit-max", type=int, default=int(env("DEBIT_MAX", "500")),
                   help="messages par seconde et par source (0 = sans limite)")
    p.add_argument("--limite", type=int, default=int(env("LIMITE", "0")) or None,
                   help="nombre de lignes lues par fichier (pour les tests)")
    p.add_argument("--boucle", action="store_true", default=env("BOUCLE", "false").lower() == "true",
                   help="recommence au début une fois le fichier terminé")
    p.add_argument("--stats", type=float, default=float(env("STATS_SECONDES", "10")))
    return p.parse_args(argv)


def main(argv=None):
    args = options(argv)
    noms = [s.strip() for s in args.sources.split(",") if s.strip()]
    inconnues = [n for n in noms if n not in sources.LECTEURS]
    if inconnues:
        log.error("sources inconnues : %s", inconnues)
        return 2

    def stop(*_):
        log.info("arrêt demandé, vidage de la file d'envoi...")
        arret.set()
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    producteur = creer_producteur(args.bootstrap)
    log.info("connexion à %s, topics %s / %s, vitesse x%s", args.bootstrap, args.topic, args.topic_rejets, args.vitesse)

    threading.Thread(target=afficher_stats, args=(args.stats,), name="stats", daemon=True).start()
    fils = [threading.Thread(target=rejouer, args=(n, producteur, args), name=n) for n in noms]
    for f in fils:
        f.start()
    while any(f.is_alive() for f in fils):
        for f in fils:
            f.join(0.5)
        producteur.poll(0)

    restants = producteur.flush(30)
    final = compteurs.copie()
    log.info("terminé : %s, messages non livrés : %d", final, restants)
    return 1 if restants or final.get("erreurs_livraison") else 0


if __name__ == "__main__":
    sys.exit(main())
