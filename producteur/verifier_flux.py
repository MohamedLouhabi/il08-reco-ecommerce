# -*- coding: utf-8 -*-
"""Petit consommateur de contrôle : lit un topic et affiche les messages et la répartition par partition.

Exemple : python verifier_flux.py --topic interactions --nombre 20
"""
import argparse
import json
import os
from collections import Counter

from confluent_kafka import Consumer, KafkaError


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=os.environ.get("TOPIC_INTERACTIONS", "interactions"))
    p.add_argument("--nombre", type=int, default=10, help="messages à lire avant de s'arrêter")
    p.add_argument("--debut", action="store_true", help="lire depuis le début du topic")
    p.add_argument("--silencieux", action="store_true", help="n'affiche que le résumé")
    a = p.parse_args()

    c = Consumer({
        "bootstrap.servers": a.bootstrap,
        "group.id": "il08-verification-%d" % os.getpid(),
        "auto.offset.reset": "earliest" if a.debut else "latest",
        "enable.auto.commit": False,
    })
    c.subscribe([a.topic])
    parts, types, sources_vues, lus, vides = Counter(), Counter(), Counter(), 0, 0
    try:
        while lus < a.nombre and vides < 20:
            m = c.poll(1.0)
            if m is None:
                vides += 1
                continue
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    print("erreur :", m.error())
                continue
            vides = 0
            lus += 1
            v = json.loads(m.value())
            parts[m.partition()] += 1
            types[v.get("event_type", v.get("raison"))] += 1
            sources_vues[v.get("source")] += 1
            if not a.silencieux:
                print("p%d off=%d key=%s %s" % (m.partition(), m.offset(),
                                                (m.key() or b"").decode(), json.dumps(v, ensure_ascii=False)))
    finally:
        c.close()
    print("\n%d messages lus sur %s" % (lus, a.topic))
    print("par partition :", dict(sorted(parts.items())))
    print("par type      :", dict(types))
    print("par source    :", dict(sources_vues))


if __name__ == "__main__":
    main()
