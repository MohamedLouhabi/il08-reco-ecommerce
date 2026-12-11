# -*- coding: utf-8 -*-
"""Tests du nettoyage Bronze -> Silver et des agrégats Gold (Spark local, sans MinIO ni Hudi).
 
Lancement : docker compose run --rm --no-deps spark-silver python3 -m pytest -q tests
"""
import json
import os
import sys
from datetime import datetime
 
import pytest
from pyspark.sql import SparkSession
 
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "jobs"))
 
import bronze_vers_silver as bvs  # noqa: E402
import silver_vers_gold as svg  # noqa: E402
 
 
@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests-lakehouse")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()
 
 
def message(**champs):
    m = {"event_id": "e1", "source": "retailrocket", "event_type": "view", "user_id": "rr_1",
         "item_id": "rr_10", "event_time": "2015-06-01T10:00:00Z", "order_id": None, "quantity": 1,
         "price": None, "country": None, "ingested_at": "2026-12-08T10:00:00Z"}
    m.update(champs)
    return json.dumps(m)
 
 
def bronze(spark, valeurs):
    lignes = [("k", v, "interactions", 0, i, datetime(2026, 12, 8, 10, 0, i % 60), datetime(2026, 12, 8),
               datetime(2026, 12, 8).date()) for i, v in enumerate(valeurs)]
    return spark.createDataFrame(lignes, bvs.SCHEMA_BRONZE)
 
 
def test_message_valide(spark):
    valides, invalides = bvs.nettoyer(bronze(spark, [message(event_type="purchase", price=2.5, quantity=4,
                                                             order_id="rr_99")]))
    assert invalides.count() == 0
    r = valides.first()
    assert r.event_type == "purchase" and r.score_implicite == 5.0
    assert r.montant == 10.0 and r.event_month == "2015-06" and str(r.event_date) == "2015-06-01"
 
 
def test_scores_implicites(spark):
    valides, _ = bvs.nettoyer(bronze(spark, [message(event_id="a", event_type="view"),
                                             message(event_id="b", event_type="addtocart"),
                                             message(event_id="c", event_type="purchase")]))
    assert {r.event_type: r.score_implicite for r in valides.collect()} == {"view": 1.0, "addtocart": 3.0,
                                                                          "purchase": 5.0}
 
 
@pytest.mark.parametrize("valeur, raison", [
    ("pas du json", "JSON illisible ou event_id manquant"),
    (message(user_id=None), "user_id manquant"),
    (message(item_id=""), "item_id manquant"),
    (message(event_type="click"), "event_type inconnu"),
    (message(event_time="hier"), "event_time invalide"),
    (message(quantity=0), "quantité négative ou nulle"),
    (message(price=-1.0), "prix négatif ou nul"),
])
def test_rejets(spark, valeur, raison):
    valides, invalides = bvs.nettoyer(bronze(spark, [valeur]))
    assert valides.count() == 0
    assert invalides.first().raison_rejet == raison
 
 
def test_dedoublonnage_garde_la_version_la_plus_recente(spark):
    valides, _ = bvs.nettoyer(bronze(spark, [
        message(event_id="x", quantity=1, ingested_at="2026-12-08T10:00:00Z"),
        message(event_id="x", quantity=3, ingested_at="2026-12-08T11:00:00Z"),
        message(event_id="y")]))
    d = {r.event_id: r.quantity for r in bvs.dedoublonner(valides).collect()}
    assert d == {"x": 3, "y": 1}
 
 
def test_tables_gold(spark):
    valides, _ = bvs.nettoyer(bronze(spark, [
        message(event_id="1", user_id="u1", item_id="p1", event_type="view"),
        message(event_id="2", user_id="u1", item_id="p1", event_type="purchase", order_id="o1", price=2.0,
                quantity=2),
        message(event_id="3", user_id="u1", item_id="p2", event_type="purchase", order_id="o1", price=1.0),
        message(event_id="4", user_id="u2", item_id="p1", event_type="view"),
    ]))
    pop = {r.item_id: r for r in svg.produits_populaires(valides).collect()}
    assert pop["p1"].nb_vues == 2 and pop["p1"].nb_achats == 1 and pop["p1"].rang == 1
    assert pop["p1"].taux_conversion == 0.5 and pop["p1"].chiffre_affaires == 4.0
 
    scores = {r.cle: r.score for r in svg.scores_utilisateur_produit(valides).collect()}
    assert scores == {"u1|p1": 6.0, "u1|p2": 5.0, "u2|p1": 1.0}
 
    panier = svg.paniers(valides).first()
    assert panier.order_id == "o1" and panier.produits == ["p1", "p2"] and panier.montant == 5.0
 