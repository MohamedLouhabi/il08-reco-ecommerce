# -*- coding: utf-8 -*-
"""Tests de conversion des lignes vers le format commun (sans Kafka). Lancer : python -m pytest producteur/tests"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import sources  # noqa: E402

CHAMPS = {"event_id", "source", "event_type", "user_id", "item_id", "event_time",
          "order_id", "quantity", "price", "country"}


def rr(**k):
    ligne = {"timestamp": 1433221332117, "visitorid": "257597", "event": "view", "itemid": "355908",
             "transactionid": None}
    ligne.update(k)
    return ligne


def orl(**k):
    ligne = {"Invoice": "489434", "StockCode": "85048", "Description": "15CM CHRISTMAS GLASS BALL",
             "Quantity": 12, "InvoiceDate": "2009-12-01T07:45:00", "Price": 6.95,
             "Customer ID": 13085.0, "Country": "United Kingdom"}
    ligne.update(k)
    return ligne


def test_retailrocket_vue():
    m, raison = sources.convertir_retailrocket(rr())
    assert raison is None
    assert set(m) == CHAMPS
    assert m["event_type"] == "view"
    assert m["user_id"] == "rr_257597" and m["item_id"] == "rr_355908"
    assert m["event_time"] == "2015-06-02T05:02:12Z"
    assert m["order_id"] is None and m["quantity"] == 1


def test_retailrocket_transaction_devient_purchase():
    m, _ = sources.convertir_retailrocket(rr(event="transaction", transactionid="4000"))
    assert m["event_type"] == "purchase"
    assert m["order_id"] == "rr_4000"


def test_retailrocket_rejets():
    assert sources.convertir_retailrocket(rr(visitorid=None))[1] == "visitorid manquant"
    assert "inconnu" in sources.convertir_retailrocket(rr(event="click"))[1]
    assert sources.convertir_retailrocket(rr(timestamp="abc"))[1] == "timestamp invalide"


def test_online_retail_achat():
    m, raison = sources.convertir_online_retail(orl())
    assert raison is None
    assert set(m) == CHAMPS
    assert m["event_type"] == "purchase"
    assert m["user_id"] == "or_13085"          # pas de « .0 » venu du float
    assert m["order_id"] == "or_489434"
    assert m["quantity"] == 12 and m["price"] == 6.95
    assert m["event_time"] == "2009-12-01T07:45:00Z"


def test_online_retail_rejets():
    assert sources.convertir_online_retail(orl(Invoice="C489449"))[1] == "facture annulée"
    assert sources.convertir_online_retail(orl(**{"Customer ID": None}))[1] == "client absent"
    assert sources.convertir_online_retail(orl(Quantity=-3))[1] == "quantité négative ou nulle"
    assert sources.convertir_online_retail(orl(Price=0))[1] == "prix négatif ou nul"


def test_event_id_stable_et_distinct():
    a, _ = sources.convertir_online_retail(orl())
    b, _ = sources.convertir_online_retail(orl())
    c, _ = sources.convertir_online_retail(orl(Quantity=13))
    assert a["event_id"] == b["event_id"]
    assert a["event_id"] != c["event_id"]


def test_lecture_triee(tmp_path):
    f = tmp_path / "events.csv"
    f.write_text("timestamp,visitorid,event,itemid,transactionid\n"
                 "1433221999000,2,view,10,\n"
                 "1433221000000,1,addtocart,11,\n"
                 "1433221500000,,view,12,\n")
    sortie = list(sources.lire_retailrocket(str(f)))
    dates = [m["event_time"] for _, (m, _) in sortie if m]
    assert dates == sorted(dates)
    assert sum(1 for _, (m, _) in sortie if m is None) == 1
