# -*- coding: utf-8 -*-
"""Consumer de contrôle : lit un topic et affiche les messages, leur partition et leur offset.

Exemple : python verifier_flux.py --topic interactions --debut --nombre 20
"""
import argparse
import json
import os
from collections import Counter

from kafka import KafkaConsumer


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default="interactions")
    p.add_argument("--nombre", type=int, default=10, help="messages à lire avant de s'arrêter")
    p.add_argument("--debut", action="store_true", help="lire depuis le début du topic (offset 0)")
    p.add_argument("--silencieux", action="store_true", help="n'affiche que le résumé")
    a = p.parse_args()

    consumer = KafkaConsumer(
        a.topic,
        bootstrap_servers=a.bootstrap,
        group_id="verification",                                # consumer group
        auto_offset_reset="earliest" if a.debut else "latest",  # où commencer sans offset enregistré
        enable_auto_commit=False,         # on ne retient pas la position : chaque lancement relit
        consumer_timeout_ms=15000,        # s'arrête après 15 s sans nouveau message
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    par_partition, par_type, par_source = Counter(), Counter(), Counter()
    lus = 0
    for msg in consumer:
        lus += 1
        v = msg.value
        par_partition[msg.partition] += 1
        par_type[v.get("event_type", v.get("raison"))] += 1
        par_source[v.get("source")] += 1
        if not a.silencieux:
            cle = msg.key.decode("utf-8") if msg.key else None
            print("partition=%d offset=%d key=%s %s" % (msg.partition, msg.offset, cle, json.dumps(v, ensure_ascii=False)))
        if lus >= a.nombre:
            break
    consumer.close()

    print("\n%d messages lus sur le topic %s" % (lus, a.topic))
    print("par partition :", dict(sorted(par_partition.items())))
    print("par type      :", dict(par_type))
    print("par source    :", dict(par_source))


if __name__ == "__main__":
    main()
