# -*- coding: utf-8 -*-
"""Recommandations personnalisées par filtrage collaboratif ALS (Spark MLlib, partie Étudiant 3).

Feedback implicite : chaque interaction (client, produit) reçoit le poids de commun.SCORES_IMPLICITES
(vue 1, panier 3, achat 5) ; la somme est lissée par log(1 + x) pour qu'un produit vu 200 fois
n'écrase pas tout le reste.

Un modèle est entraîné **par source** : les clients et produits Retailrocket et Online Retail n'ont rien
en commun, un modèle unique pourrait recommander un produit d'un site à un client de l'autre.

Évaluation (avant l'entraînement final) : découpage 80/20 des couples (client, produit), top-K calculé
sur l'échantillon d'apprentissage pour un sous-ensemble de clients, comparé aux produits du test
(precision@K, recall@K, NDCG@K, MAP@K) et à une référence « produits les plus populaires ».

Sorties Gold :
  - recommandations_client : user_id -> top K [(rang, item_id, score)], upsert sur user_id ;
  - metriques_modeles      : paramètres et métriques de chaque entraînement.
"""
import json
import logging
from datetime import datetime, timezone

from pyspark.ml.evaluation import RankingEvaluator
from pyspark.ml.feature import StringIndexer
from pyspark.ml.recommendation import ALS
from pyspark.sql import Window
from pyspark.sql import functions as F

import commun

log = logging.getLogger("traitements.als")


def _entier(nom, defaut):
    return int(commun.env(nom, str(defaut)))


def _reel(nom, defaut):
    return float(commun.env(nom, str(defaut)))


def parametres():
    return {
        "rang": _entier("ALS_RANG", 20),
        "iterations": _entier("ALS_ITERATIONS", 10),
        "regularisation": _reel("ALS_REGULARISATION", 0.1),
        "alpha": _reel("ALS_ALPHA", 10.0),
        "top_k": _entier("ALS_TOP_K", 10),
        "min_produits_client": _entier("ALS_MIN_PRODUITS_CLIENT", 2),
        "min_clients_produit": _entier("ALS_MIN_CLIENTS_PRODUIT", 2),
        # achats : on ne recommande pas un produit déjà acheté ; tout : ni vu ni acheté ; rien : aucun filtre
        "exclure": commun.env("ALS_EXCLURE", "achats"),
        "evaluer": commun.env("ALS_EVALUER", "true").lower() == "true",
        "clients_evaluation": _entier("ALS_CLIENTS_EVALUATION", 2000),
        "graine": _entier("ALS_GRAINE", 42),
    }


# ------------------------------------------------------------------ préparation
def preparer_notes(interactions, p):
    """Une ligne par (source, client, produit) avec la note implicite et un indicateur d'achat."""
    notes = (interactions.groupBy("source", "user_id", "item_id")
             .agg(F.sum("score").alias("score_brut"),
                  F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("achete"))
             .withColumn("note", F.log1p("score_brut")))
    # clients et produits trop rares : aucune information exploitable pour la factorisation
    w_client = Window.partitionBy("source", "user_id")
    w_produit = Window.partitionBy("source", "item_id")
    notes = (notes.withColumn("n_produits", F.count("*").over(w_client))
                  .withColumn("n_clients", F.count("*").over(w_produit))
                  .where((F.col("n_produits") >= p["min_produits_client"])
                         & (F.col("n_clients") >= p["min_clients_produit"]))
                  .drop("n_produits", "n_clients"))
    return notes


def indexer(notes):
    """ALS demande des identifiants entiers : user_id -> u, item_id -> i."""
    idx_u = StringIndexer(inputCol="user_id", outputCol="u_d", handleInvalid="skip").fit(notes)
    idx_i = StringIndexer(inputCol="item_id", outputCol="i_d", handleInvalid="skip").fit(notes)
    return (idx_i.transform(idx_u.transform(notes))
            .withColumn("u", F.col("u_d").cast("int"))
            .withColumn("i", F.col("i_d").cast("int"))
            .drop("u_d", "i_d"))


def modele_als(p):
    return ALS(userCol="u", itemCol="i", ratingCol="note", implicitPrefs=True,
               rank=p["rang"], maxIter=p["iterations"], regParam=p["regularisation"], alpha=p["alpha"],
               nonnegative=True, coldStartStrategy="drop", seed=p["graine"], checkpointInterval=5)


def top_k(modele, clients, exclus, k, marge):
    """Top-k par client (colonnes u, i, score, rang) en retirant les couples (u, i) de « exclus »."""
    recos = (modele.recommendForUserSubset(clients, k + marge)
             .select("u", F.posexplode("recommendations").alias("pos", "r"))
             .select("u", F.col("r.i").alias("i"), F.col("r.rating").alias("score"), "pos"))
    if exclus is not None:
        recos = recos.join(exclus.select("u", "i"), ["u", "i"], "left_anti")
    w = Window.partitionBy("u").orderBy(F.col("pos"))
    return recos.withColumn("rang", F.row_number().over(w)).where(F.col("rang") <= k).drop("pos")


# ------------------------------------------------------------------- évaluation
def _metriques(predictions, k):
    """predictions : colonnes prediction (array<double>) et label (array<double>)."""
    resultat = {}
    for nom in ("precisionAtK", "recallAtK", "ndcgAtK", "meanAveragePrecisionAtK"):
        ev = RankingEvaluator(predictionCol="prediction", labelCol="label", metricName=nom, k=k)
        resultat[nom] = round(ev.evaluate(predictions), 5)
    return resultat


def evaluer(notes_idx, p):
    """Compare ALS à la référence « top produits populaires » sur un découpage 80/20."""
    k = p["top_k"]
    appr, test = notes_idx.randomSplit([0.8, 0.2], seed=p["graine"])
    appr = appr.cache()
    # on n'évalue que les clients présents des deux côtés (sinon ALS n'a aucun facteur pour eux)
    clients = (test.select("u").distinct()
               .join(appr.select("u").distinct(), "u")
               .orderBy(F.rand(p["graine"])).limit(p["clients_evaluation"]).cache())
    n_clients = clients.count()
    if n_clients == 0:
        appr.unpersist()
        return {"clients_evalues": 0}

    modele = modele_als(p).fit(appr)
    attendus = (test.join(clients, "u")
                .groupBy("u").agg(F.collect_set(F.col("i").cast("double")).alias("label")))

    def comme_liste(recos):
        return (recos.groupBy("u")
                .agg(F.array_sort(F.collect_list(F.struct("rang", F.col("i").cast("double").alias("i"))))
                     .alias("r"))
                .select("u", F.col("r.i").alias("prediction")))

    recos_als = comme_liste(top_k(modele, clients, appr, k, marge=50))
    metr_als = _metriques(attendus.join(recos_als, "u", "left")
                          .withColumn("prediction", F.coalesce("prediction", F.array().cast("array<double>"))), k)

    # référence : les produits les plus populaires de l'apprentissage, hors produits déjà vus
    populaires = (appr.groupBy("i").agg(F.sum("note").alias("score")).orderBy(F.desc("score"))
                  .limit(k + 50))
    recos_pop = (clients.crossJoin(populaires)
                 .join(appr.select("u", "i"), ["u", "i"], "left_anti")
                 .withColumn("rang", F.row_number().over(Window.partitionBy("u").orderBy(F.desc("score"))))
                 .where(F.col("rang") <= k))
    metr_pop = _metriques(attendus.join(comme_liste(recos_pop), "u", "left")
                          .withColumn("prediction", F.coalesce("prediction", F.array().cast("array<double>"))), k)

    appr.unpersist()
    clients.unpersist()
    return {"clients_evalues": n_clients, "k": k, "als": metr_als, "reference_populaires": metr_pop}


# ---------------------------------------------------------------- entraînement
def calculer_source(notes, source, p):
    """Entraîne ALS pour une source. Retourne (recommandations ou None, métriques, notes en cache)."""
    notes_src = indexer(notes.where(F.col("source") == source)).cache()
    n_lignes = notes_src.count()
    n_clients = notes_src.select("u").distinct().count()
    n_produits = notes_src.select("i").distinct().count()
    infos = {"lignes": n_lignes, "clients": n_clients, "produits": n_produits}
    log.info("ALS %s : %d couples, %d clients, %d produits", source, n_lignes, n_clients, n_produits)
    if n_clients < 2 or n_produits < 2:
        log.warning("ALS %s : pas assez de données, source ignorée", source)
        return None, infos, notes_src

    if p["evaluer"]:
        infos["evaluation"] = evaluer(notes_src, p)
        log.info("ALS %s : évaluation %s", source, json.dumps(infos["evaluation"]))

    modele = modele_als(p).fit(notes_src)
    if p["exclure"] == "tout":
        exclus = notes_src
    elif p["exclure"] == "achats":
        exclus = notes_src.where(F.col("achete") == 1)
    else:
        exclus = None
    clients = notes_src.select("u").distinct()
    recos = top_k(modele, clients, exclus, p["top_k"], marge=20 if exclus is not None else 0)

    # retour aux identifiants d'origine
    ids_u = notes_src.select("u", "user_id").distinct()
    ids_i = notes_src.select("i", "item_id").distinct()
    vus = notes_src.groupBy("u").agg(F.count("*").alias("nb_produits_vus"))
    resultat = (recos.join(ids_i, "i").join(ids_u, "u").join(vus, "u")
                .groupBy("user_id", "nb_produits_vus")
                .agg(F.array_sort(F.collect_list(F.struct(
                    "rang", "item_id", F.round(F.col("score").cast("double"), 5).alias("score"))))
                    .alias("recommandations"))
                .withColumn("source", F.lit(source))
                .withColumn("modele", F.lit("als"))
                .withColumn("genere_le", F.current_timestamp())
                .select("user_id", "source", "recommandations", "nb_produits_vus", "modele", "genere_le"))
    return resultat, infos, notes_src


def calculer(spark, interactions):
    """Retourne (recommandations de toutes les sources, {source: métriques}) sans rien écrire."""
    p = parametres()
    spark.sparkContext.setCheckpointDir(commun.env("SPARK_CHECKPOINT_LOCAL", "/tmp/spark-checkpoints"))
    notes = preparer_notes(interactions, p).cache()
    sources = sorted(r.source for r in notes.select("source").distinct().collect())
    tout, metriques, caches = None, {}, []
    for source in sources:
        recos, infos, notes_src = calculer_source(notes, source, p)
        caches.append(notes_src)
        metriques[source] = infos
        if recos is not None:
            tout = recos if tout is None else tout.unionByName(recos)
    return tout, metriques, p, caches + [notes]


def metriques_en_lignes(spark, modele, metriques, p, par_source=False):
    """Une ligne par (modèle, source) pour la table Gold metriques_modeles.
    par_source=True : p est un dictionnaire {source: paramètres}."""
    maintenant = datetime.now(timezone.utc)
    lignes = [("%s_%s_%s" % (modele, src, maintenant.strftime("%Y%m%dT%H%M%S")), modele, src,
               json.dumps(p.get(src, {}) if par_source else p, ensure_ascii=False),
               json.dumps(m, ensure_ascii=False), maintenant)
              for src, m in metriques.items()]
    return spark.createDataFrame(lignes, "run_id STRING, modele STRING, source STRING, parametres STRING, "
                                         "metriques STRING, genere_le TIMESTAMP")


def executer(spark, interactions):
    recos, metriques, p, caches = calculer(spark, interactions)
    n = 0
    if recos is not None:
        recos = recos.cache()
        n = recos.count()
        commun.ecrire_hudi(recos, commun.chemin_gold("recommandations_client"), "recommandations_client",
                           cle="user_id", precombine="genere_le")
        recos.select("user_id", "source", "nb_produits_vus",
                     F.slice("recommandations", 1, 3).alias("top3")).show(5, truncate=False)
        recos.unpersist()
    else:
        log.warning("ALS : aucune recommandation produite")
    commun.ecrire_hudi(metriques_en_lignes(spark, "als", metriques, p), commun.chemin_gold("metriques_modeles"),
                       "metriques_modeles", cle="run_id", precombine="genere_le")
    for c in caches:
        c.unpersist()
    log.info("Gold : recommandations_client (%d clients) | métriques %s", n, json.dumps(metriques))
    return {"recommandations_client": n}
