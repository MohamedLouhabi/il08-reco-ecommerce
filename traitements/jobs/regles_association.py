# -*- coding: utf-8 -*-
"""Règles « souvent achetés ensemble » avec FPGrowth (Spark MLlib, partie Étudiant 3).

Un panier = les produits distincts d'une même commande (order_id : facture Online Retail ou transaction
Retailrocket). FPGrowth est lancé séparément pour chaque source car les deux catalogues sont distincts
et n'ont pas la même densité : Retailrocket a peu de paniers multi-produits, son support minimal par
défaut est donc plus bas.

Sorties Gold (réécrites entièrement à chaque exécution : une règle qui n'est plus fréquente disparaît) :
  - regles_association : antécédent => conséquent, support, confiance, lift ;
  - produits_associes  : pour chaque produit, les K produits les plus souvent achetés avec lui.
"""
import json
import logging

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import Window
from pyspark.sql import functions as F

import commun

log = logging.getLogger("traitements.fpgrowth")

SUPPORTS_PAR_DEFAUT = {"online_retail": 0.01, "retailrocket": 0.0005}


def parametres(source):
    defaut = SUPPORTS_PAR_DEFAUT.get(source, 0.01)
    return {
        "support_min": float(commun.env("FP_SUPPORT_MIN_%s" % source.upper(), commun.env("FP_SUPPORT_MIN", defaut))),
        "confiance_min": float(commun.env("FP_CONFIANCE_MIN", "0.2")),
        "lift_min": float(commun.env("FP_LIFT_MIN", "1.0")),
        "regles_max": int(commun.env("FP_REGLES_MAX", "5000")),
        "top_k": int(commun.env("FP_TOP_K", "10")),
        # une règle doit reposer sur au moins N paniers, sinon un achat isolé devient une « règle »
        "paniers_min": int(commun.env("FP_MIN_PANIERS", "3")),
    }


def paniers(interactions):
    """Une ligne par commande : (source, order_id, items). Les paniers d'un seul produit restent :
    ils comptent dans le total des transactions, donc dans le calcul du support."""
    return (interactions.where((F.col("event_type") == "purchase") & F.col("order_id").isNotNull())
            .groupBy("source", "order_id")
            .agg(F.array_sort(F.collect_set("item_id")).alias("items")))


def calculer_source(paniers_src, source):
    p = parametres(source)
    n_paniers = paniers_src.count()
    n_multi = paniers_src.where(F.size("items") >= 2).count()
    infos = {"paniers": n_paniers, "paniers_multi_produits": n_multi}
    if n_multi == 0:
        log.warning("FPGrowth %s : aucun panier de 2 produits ou plus, source ignorée", source)
        return None, infos, p

    support = max(p["support_min"], float(p["paniers_min"]) / n_paniers)
    infos["support_utilise"] = round(support, 6)
    modele = FPGrowth(itemsCol="items", minSupport=support, minConfidence=p["confiance_min"]) \
        .fit(paniers_src)
    regles = (modele.associationRules
              .where(F.col("lift") >= p["lift_min"])
              .orderBy(F.desc("lift"), F.desc("confidence"))
              .limit(p["regles_max"])
              .select(F.array_sort("antecedent").alias("antecedent"),
                      F.array_sort("consequent").alias("consequent"),
                      F.round("support", 6).alias("support"),
                      F.round("confidence", 5).alias("confiance"),
                      F.round("lift", 5).alias("lift"))
              .withColumn("source", F.lit(source))
              .withColumn("nb_antecedents", F.size("antecedent"))
              .withColumn("regle_id", F.sha1(F.concat_ws("=>", F.concat_ws(",", "antecedent"),
                                                          F.concat_ws(",", "consequent"), F.lit(source))))
              .withColumn("genere_le", F.current_timestamp())
              .select("regle_id", "source", "antecedent", "consequent", "nb_antecedents",
                      "support", "confiance", "lift", "genere_le")).cache()
    infos["regles"] = regles.count()
    infos["itemsets_frequents"] = modele.freqItemsets.count()
    log.info("FPGrowth %s : %s", source, json.dumps(infos))
    return regles, infos, p


def produits_associes(regles, top_k):
    """Vue « achetés ensemble » par produit, à partir des règles à un seul antécédent."""
    simples = (regles.where(F.col("nb_antecedents") == 1)
               .select(F.col("antecedent")[0].alias("item_id"), "source",
                       F.explode("consequent").alias("associe"), "confiance", "lift", "support"))
    w = Window.partitionBy("item_id").orderBy(F.desc("confiance"), F.desc("lift"), "associe")
    return (simples.withColumn("rang", F.row_number().over(w)).where(F.col("rang") <= top_k)
            .groupBy("item_id", "source")
            .agg(F.array_sort(F.collect_list(F.struct(
                "rang", F.col("associe").alias("item_id"), "confiance", "lift", "support"))).alias("associes"))
            .withColumn("genere_le", F.current_timestamp()))


def calculer(interactions):
    """Retourne (regles, produits_associes, {source: infos}) sans rien écrire."""
    tous = paniers(interactions).cache()
    sources = sorted(r.source for r in tous.select("source").distinct().collect())
    regles, metriques, top_k = None, {}, 10
    for source in sources:
        r, infos, p = calculer_source(tous.where(F.col("source") == source), source)
        metriques[source] = dict(infos, parametres=p)
        top_k = p["top_k"]
        if r is not None:
            regles = r if regles is None else regles.unionByName(r)
    associes = produits_associes(regles, top_k) if regles is not None else None
    return regles, associes, metriques


def executer(spark, interactions):
    from recommandations_als import metriques_en_lignes

    regles, associes, metriques = calculer(interactions)
    n_r = n_a = 0
    if regles is not None and regles.count() > 0:
        n_r = regles.count()
        associes = associes.cache()
        n_a = associes.count()
        commun.ecrire_hudi(regles, commun.chemin_gold("regles_association"), "regles_association",
                           cle="regle_id", precombine="genere_le", operation="insert_overwrite_table")
        if n_a:
            commun.ecrire_hudi(associes, commun.chemin_gold("produits_associes"), "produits_associes",
                               cle="item_id", precombine="genere_le", operation="insert_overwrite_table")
        regles.orderBy(F.desc("lift")).select("source", "antecedent", "consequent", "support",
                                              "confiance", "lift").show(10, truncate=False)
    else:
        log.warning("FPGrowth : aucune règle trouvée (baisser FP_SUPPORT_MIN ou FP_CONFIANCE_MIN ?)")
    params = {s: m.pop("parametres") for s, m in metriques.items()}
    commun.ecrire_hudi(metriques_en_lignes(spark, "fpgrowth", metriques, params, par_source=True),
                       commun.chemin_gold("metriques_modeles"), "metriques_modeles",
                       cle="run_id", precombine="genere_le")
    log.info("Gold : regles_association (%d règles), produits_associes (%d produits)", n_r, n_a)
    return {"regles_association": n_r, "produits_associes": n_a}
