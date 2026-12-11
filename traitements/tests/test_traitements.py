# -*- coding: utf-8 -*-
"""Tests des traitements Spark (partie 3) sur un petit jeu synthétique, sans Kafka ni MinIO.

Lancement (dans l'image Spark) :
    docker compose run --rm --no-deps spark-traitements python3 -m unittest discover -s traitements/tests -v
"""
import json
import os
import random
import shutil
import sys
import tempfile
import unittest

ICI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(ICI, "..", "jobs"))

os.environ.setdefault("ALS_ITERATIONS", "8")
os.environ.setdefault("ALS_RANG", "4")
os.environ.setdefault("ALS_CLIENTS_EVALUATION", "50")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import donnees  # noqa: E402
import produits_populaires  # noqa: E402
import recommandations_als  # noqa: E402
import regles_association  # noqa: E402


def evt(eid, source, type_, user, item, time, order=None, qte=1, prix=None):
    return {"event_id": eid, "source": source, "event_type": type_, "user_id": user, "item_id": item,
            "event_time": time, "order_id": order, "quantity": qte, "price": prix, "country": None,
            "ingested_at": "2026-12-01T00:00:00Z"}


def jeu_synthetique():
    rnd = random.Random(1)
    lignes, n = [], 0

    def ajoute(*a, **k):
        nonlocal n
        n += 1
        lignes.append(evt("e%05d" % n, *a, **k))

    # Retailrocket : deux groupes de clients aux goûts distincts (produits x* et y*)
    for groupe, produits in (("x", ["rr_x%d" % i for i in range(6)]), ("y", ["rr_y%d" % i for i in range(6)])):
        for c in range(15):
            user = "rr_%s%02d" % (groupe, c)
            for item in rnd.sample(produits, 4):
                ajoute("retailrocket", "view", user, item, "2015-06-%02dT10:00:00Z" % rnd.randint(1, 28))
            ajoute("retailrocket", "addtocart", user, produits[0], "2015-06-29T10:00:00Z")
            ajoute("retailrocket", "purchase", user, produits[0], "2015-06-30T10:00:00Z", order="rr_t%s%d" % (groupe, c))
    # Online Retail : A et B toujours achetés ensemble, C seul
    for f in range(40):
        user, order, jour = "or_%d" % (f % 10), "or_%d" % (500000 + f), "2010-12-%02dT09:00:00Z" % (1 + f % 20)
        if f < 25:
            ajoute("online_retail", "purchase", user, "or_A", jour, order=order, qte=2, prix=1.5)
            ajoute("online_retail", "purchase", user, "or_B", jour, order=order, qte=1, prix=3.0)
        else:
            ajoute("online_retail", "purchase", user, "or_C", jour, order=order, qte=1, prix=10.0)
    # lignes à éliminer par nettoyer()
    lignes.append(lignes[0])                                                           # doublon
    lignes.append(evt("bad1", "retailrocket", "click", "rr_z", "rr_x0", "2015-06-01T00:00:00Z"))  # type inconnu
    lignes.append(evt("bad2", "retailrocket", "view", None, "rr_x0", "2015-06-01T00:00:00Z"))     # client absent
    lignes.append(evt("bad3", "retailrocket", "view", "rr_z", "rr_x0", "pas une date"))           # date illisible
    return lignes, n


class TestTraitements(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("tests-traitements")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.dossier = tempfile.mkdtemp()
        os.environ["SPARK_CHECKPOINT_LOCAL"] = os.path.join(cls.dossier, "chk")
        lignes, cls.n_valides = jeu_synthetique()
        with open(os.path.join(cls.dossier, "interactions.json"), "w") as f:
            for l in lignes:
                f.write(json.dumps(l) + "\n")
        cls.interactions = donnees.charger_interactions(
            cls.spark, "fichier:" + os.path.join(cls.dossier, "interactions.json"))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.dossier, ignore_errors=True)

    def test_nettoyage(self):
        df = self.interactions
        self.assertEqual(df.count(), self.n_valides)                     # doublon et lignes invalides retirés
        self.assertEqual(dict(df.dtypes)["event_time"], "timestamp")
        scores = {r.event_type: r.score for r in df.select("event_type", "score").distinct().collect()}
        self.assertEqual(scores, {"view": 1.0, "addtocart": 3.0, "purchase": 5.0})

    def test_nettoyage_silver_horodatage_deja_type(self):
        brut = self.interactions.drop("score", "jour")                   # event_time déjà en timestamp
        self.assertEqual(donnees.nettoyer(brut).count(), self.n_valides)

    def test_produits_populaires(self):
        produits, activite = produits_populaires.calculer(self.spark, self.interactions)
        p = {r.item_id: r for r in produits.collect()}
        self.assertEqual(p["or_A"].nb_achats, 25)
        self.assertEqual(p["or_A"].quantite_vendue, 50)
        self.assertAlmostEqual(p["or_A"].chiffre_affaires, 75.0)
        self.assertIsNone(p["or_A"].taux_conversion)                     # jamais vu : pas de conversion
        self.assertEqual(p["rr_x0"].rang_source, 1)                      # acheté par tout le groupe x
        self.assertEqual(sorted(r.rang for r in p.values())[0], 1)
        self.assertEqual(activite.where(F.col("source") == "online_retail").count(), 20)
        self.assertEqual(activite.agg(F.sum("nb_evenements")).first()[0], self.n_valides)

    def test_recommandations_als(self):
        recos, metriques, p, caches = recommandations_als.calculer(self.spark, self.interactions)
        lignes = recos.collect()
        self.assertTrue(lignes)
        achats = {(r.user_id, r.item_id) for r in self.interactions.where("event_type = 'purchase'").collect()}
        for l in lignes:
            items = [r.item_id for r in l.recommandations]
            self.assertLessEqual(len(items), p["top_k"])
            self.assertEqual([r.rang for r in l.recommandations], list(range(1, len(items) + 1)))
            self.assertTrue(all(i[:3] == l.user_id[:3] for i in items), "produit d'une autre source")
            self.assertFalse(any((l.user_id, i) in achats for i in items), "produit déjà acheté recommandé")
        # les clients du groupe x se voient d'abord proposer des produits x
        x = [l for l in lignes if l.user_id.startswith("rr_x")]
        self.assertTrue(x)
        bons = sum(l.recommandations[0].item_id.startswith("rr_x") for l in x)
        self.assertGreaterEqual(bons / len(x), 0.8)
        self.assertIn("evaluation", metriques["retailrocket"])
        lignes_m = recommandations_als.metriques_en_lignes(self.spark, "als", metriques, p)
        self.assertEqual(lignes_m.count(), len(metriques))
        for c in caches:
            c.unpersist()

    def test_regles_association(self):
        regles, associes, metriques = regles_association.calculer(self.interactions)
        r = {(tuple(x.antecedent), tuple(x.consequent)): x for x in regles.collect()}
        self.assertIn((("or_A",), ("or_B",)), r)
        self.assertAlmostEqual(r[(("or_A",), ("or_B",))].confiance, 1.0)
        self.assertAlmostEqual(r[(("or_A",), ("or_B",))].support, 25 / 40, places=4)
        self.assertEqual(metriques["online_retail"]["paniers"], 40)
        a = {x.item_id: [y.item_id for y in x.associes] for x in associes.collect()}
        self.assertEqual(a["or_A"], ["or_B"])
        self.assertNotIn("or_C", a)


if __name__ == "__main__":
    unittest.main()
