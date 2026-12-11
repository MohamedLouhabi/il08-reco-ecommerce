# -*- coding: utf-8 -*-
"""Indicateurs Spark SQL pour la zone Gold (partie Étudiant 3).

- produits_populaires   : une ligne par produit (vues, paniers, achats, CA, conversion, score, rangs) ;
- activite_quotidienne  : une ligne par jour et par source (volumes, clients, commandes, CA).
"""
import logging

import commun

log = logging.getLogger("traitements.populaires")

JOURS_TENDANCE = int(commun.env("POP_JOURS_TENDANCE", "7"))

SQL_PRODUITS = """
WITH bornes AS (
    -- les données sont rejouées : la « date du jour » est le dernier événement de chaque source
    SELECT source, max(event_time) AS fin FROM interactions GROUP BY source
),
stats AS (
    SELECT i.item_id,
           i.source,
           sum(CASE WHEN i.event_type = 'view'      THEN 1 ELSE 0 END)              AS nb_vues,
           sum(CASE WHEN i.event_type = 'addtocart' THEN 1 ELSE 0 END)              AS nb_paniers,
           sum(CASE WHEN i.event_type = 'purchase'  THEN 1 ELSE 0 END)              AS nb_achats,
           count(DISTINCT i.user_id)                                                AS nb_clients,
           count(DISTINCT CASE WHEN i.event_type = 'purchase' THEN i.user_id END)   AS nb_acheteurs,
           coalesce(sum(CASE WHEN i.event_type = 'purchase' THEN i.quantity END), 0) AS quantite_vendue,
           round(coalesce(sum(CASE WHEN i.event_type = 'purchase'
                                   THEN i.quantity * i.price END), 0), 2)           AS chiffre_affaires,
           sum(i.score)                                                             AS score_popularite,
           sum(CASE WHEN i.event_time > b.fin - INTERVAL {jours} DAYS
                    THEN i.score ELSE 0 END)                                        AS score_recent,
           min(i.event_time)                                                        AS premiere_interaction,
           max(i.event_time)                                                        AS derniere_interaction
    FROM interactions i JOIN bornes b ON i.source = b.source
    GROUP BY i.item_id, i.source
)
SELECT item_id, source, nb_vues, nb_paniers, nb_achats, nb_clients, nb_acheteurs,
       quantite_vendue, chiffre_affaires, score_popularite, score_recent,
       -- conversion vue -> achat (null si le produit n'a jamais été vu, cas d'Online Retail)
       CASE WHEN nb_vues > 0 THEN round(nb_achats / nb_vues, 4) END                AS taux_conversion,
       CAST(rank() OVER (ORDER BY score_popularite DESC, nb_achats DESC, item_id) AS INT) AS rang,
       CAST(rank() OVER (PARTITION BY source
                         ORDER BY score_popularite DESC, nb_achats DESC, item_id) AS INT) AS rang_source,
       CAST(rank() OVER (PARTITION BY source
                         ORDER BY score_recent DESC, score_popularite DESC, item_id) AS INT) AS rang_tendance,
       premiere_interaction, derniere_interaction,
       current_timestamp() AS genere_le
FROM stats
"""

SQL_ACTIVITE = """
SELECT concat(source, '_', date_format(jour, 'yyyy-MM-dd'))               AS cle,
       jour,
       source,
       count(*)                                                          AS nb_evenements,
       sum(CASE WHEN event_type = 'view'      THEN 1 ELSE 0 END)         AS nb_vues,
       sum(CASE WHEN event_type = 'addtocart' THEN 1 ELSE 0 END)         AS nb_paniers,
       sum(CASE WHEN event_type = 'purchase'  THEN 1 ELSE 0 END)         AS nb_achats,
       count(DISTINCT user_id)                                           AS nb_clients,
       count(DISTINCT item_id)                                           AS nb_produits,
       count(DISTINCT order_id)                                          AS nb_commandes,
       round(coalesce(sum(CASE WHEN event_type = 'purchase'
                               THEN quantity * price END), 0), 2)        AS chiffre_affaires,
       current_timestamp()                                               AS genere_le
FROM interactions
GROUP BY source, jour
"""


def calculer(spark, interactions):
    """Retourne (produits_populaires, activite_quotidienne) sans rien écrire."""
    interactions.createOrReplaceTempView("interactions")
    produits = spark.sql(SQL_PRODUITS.format(jours=JOURS_TENDANCE))
    activite = spark.sql(SQL_ACTIVITE)
    return produits, activite


def executer(spark, interactions):
    produits, activite = calculer(spark, interactions)
    produits = produits.cache()
    activite = activite.cache()
    n_p, n_a = produits.count(), activite.count()

    commun.ecrire_hudi(produits, commun.chemin_gold("produits_populaires"), "produits_populaires",
                       cle="item_id", precombine="genere_le")
    commun.ecrire_hudi(activite, commun.chemin_gold("activite_quotidienne"), "activite_quotidienne",
                       cle="cle", precombine="genere_le")
    log.info("Gold : produits_populaires (%d produits), activite_quotidienne (%d jours x source)", n_p, n_a)
    produits.orderBy("rang").select("rang", "item_id", "source", "nb_vues", "nb_paniers", "nb_achats",
                                    "chiffre_affaires", "score_popularite").show(10, truncate=False)
    produits.unpersist()
    activite.unpersist()
    return {"produits_populaires": n_p, "activite_quotidienne": n_a}
