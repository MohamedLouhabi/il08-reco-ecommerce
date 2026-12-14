# -*- coding: utf-8 -*-
"""Tableau de bord IL-08 (partie 4) : lit la zone Gold exportée par le DAG reco_quotidien.

Trois pages :
  - Recommandations : un client, ses 10 produits recommandés et ses dernières interactions ;
  - Paniers fréquents : règles « qui achète A achète souvent B » (FPGrowth) ;
  - Activité : interactions par jour, produits les plus vus et vendus, taux de conversion,
    qualité du modèle ALS.

Les données viennent de s3a://gold/_dashboard/<table> (copie Parquet des tables Hudi Gold,
écrite par la tâche export_dashboard du DAG).
"""
import json
import os
from urllib.parse import urlparse

import pandas as pd
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import streamlit as st

st.set_page_config(page_title="IL-08 Recommandations e-commerce", page_icon="🛒", layout="wide")

DOSSIER = "gold/_dashboard"
SOURCES = {"online_retail": "Online Retail II", "retailrocket": "Retailrocket"}


# ------------------------------------------------------------------ lecture des données
@st.cache_resource
def stockage():
    url = urlparse(os.environ.get("S3_ENDPOINT", "http://minio:9000"))
    return pafs.S3FileSystem(access_key=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
                             secret_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
                             endpoint_override=url.netloc, scheme=url.scheme or "http")


@st.cache_data(ttl=300, show_spinner=False)
def table(nom):
    """Une table Gold exportée (vide si le DAG n'a pas encore tourné)."""
    try:
        return pq.read_table("%s/%s" % (DOSSIER, nom), filesystem=stockage()).to_pandas()
    except (FileNotFoundError, OSError):
        return pd.DataFrame()


@st.cache_data(ttl=300, show_spinner=False)
def historique(user_id):
    """Dernières interactions d'un client (lecture filtrée : seulement ses lignes)."""
    try:
        return pq.read_table("%s/historique_client" % DOSSIER, filesystem=stockage(),
                             filters=[("user_id", "=", user_id)]).to_pandas().sort_values("rang")
    except (FileNotFoundError, OSError):
        return pd.DataFrame()


@st.cache_resource(show_spinner="Chargement des descriptions des produits…")
def catalogue():
    """Descriptions des produits Online Retail (StockCode -> Description), si le fichier est présent."""
    chemin = os.path.join(os.environ.get("DATA_DIR", "/data"), "online_retail_II.csv")
    if not os.path.exists(chemin):
        return {}
    df = pd.read_csv(chemin, usecols=["StockCode", "Description"], dtype=str).dropna()
    df = df.drop_duplicates("StockCode", keep="last")
    return dict(zip("or_" + df["StockCode"].str.strip(), df["Description"].str.strip().str.capitalize()))


def nom_produit(item_id):
    return catalogue().get(item_id, "")


def avec_noms(df, colonne="item_id", nom="description"):
    df = df.copy()
    df[nom] = df[colonne].map(nom_produit)
    return df


def aucune_donnee():
    st.info("La zone Gold est encore vide. Dans Airflow (http://localhost:8088), active ou lance le DAG "
            "**reco_quotidien** : sa tâche *export_dashboard* prépare les données de ce tableau de bord.")


# ------------------------------------------------------------------ alertes
RETARD_MAX_HEURES = float(os.environ.get("ALERTE_RETARD_HEURES", "36"))


def alertes():
    """Liste de (niveau, message) : contrôle qualité, fraîcheur des données, qualité du modèle."""
    liste = []
    controle = table("controle_qualite").sort_values("verifie_le").tail(1) if not table("controle_qualite").empty else None
    if controle is not None and not bool(controle["ok"].iloc[0]):
        liste.append(("error", "Contrôle qualité en échec le %s : %s. Les recommandations affichées sont celles "
                      "du dernier calcul réussi." % (pd.to_datetime(controle["verifie_le"].iloc[0]).strftime("%d/%m %H:%M"),
                                                     controle["erreurs"].iloc[0])))
    recos = table("recommandations_client")
    if not recos.empty:
        age = (pd.Timestamp.now(tz="UTC") - pd.to_datetime(recos["genere_le"], utc=True).max()).total_seconds() / 3600
        if age > RETARD_MAX_HEURES:
            liste.append(("warning", "Recommandations calculées il y a %.0f h : le DAG reco_quotidien n'a pas "
                          "abouti depuis (voir Airflow, http://localhost:8088)." % age))
    metriques = table("metriques_modeles")
    if not metriques.empty:
        als = metriques[metriques["modele"] == "als"].sort_values("genere_le").groupby("source").tail(1)
        for _, m in als.iterrows():
            ev = json.loads(m["metriques"] or "{}").get("evaluation") or {}
            p_als = (ev.get("als") or {}).get("precisionAtK")
            p_pop = (ev.get("reference_populaires") or {}).get("precisionAtK")
            if p_als is not None and p_pop is not None and p_als < p_pop:
                liste.append(("warning", "%s : ALS (précision@10 = %.3f) fait moins bien que la simple liste des "
                              "produits populaires (%.3f). Il faut plus d'historique par client ou d'autres "
                              "hyperparamètres." % (SOURCES.get(m["source"], m["source"]), p_als, p_pop)))
    return liste


def afficher_alertes():
    for niveau, message in alertes():
        (st.error if niveau == "error" else st.warning)(message, icon="🚨" if niveau == "error" else "⚠️")


# ------------------------------------------------------------------ page 1
def page_recommandations():
    st.header("Recommandations par client")
    recos = table("recommandations_client")
    if recos.empty:
        return aucune_donnee()

    c1, c2 = st.columns([1, 2])
    source = c1.radio("Source", sorted(recos["source"].unique()), format_func=SOURCES.get, horizontal=True)
    clients = recos[recos["source"] == source].sort_values("nb_produits_vus", ascending=False)
    user_id = c2.selectbox("Client (trié par nombre de produits vus)", clients["user_id"],
                           format_func=lambda u: "%s  (%d produits vus)"
                           % (u, clients.set_index("user_id").at[u, "nb_produits_vus"]))
    ligne = clients[clients["user_id"] == user_id].iloc[0]

    gauche, droite = st.columns(2)
    with gauche:
        st.subheader("10 produits recommandés")
        top = pd.DataFrame(list(ligne["recommandations"]))
        top = avec_noms(top)[["rang", "item_id", "description", "score"]]
        st.dataframe(top, hide_index=True, width="stretch")
        st.caption("Modèle %s, calculé le %s. Les produits déjà achetés sont exclus."
                   % (ligne["modele"].upper(), pd.to_datetime(ligne["genere_le"]).strftime("%d/%m/%Y %H:%M")))
    with droite:
        st.subheader("Ses dernières interactions")
        hist = historique(user_id)
        if hist.empty:
            st.write("Aucun historique exporté pour ce client.")
        else:
            hist = avec_noms(hist)[["event_time", "event_type", "item_id", "description", "quantity", "price"]]
            st.dataframe(hist, hide_index=True, width="stretch")


# ------------------------------------------------------------------ page 2
def page_paniers():
    st.header("Paniers fréquents (FPGrowth)")
    regles = table("regles_association")
    if regles.empty:
        return aucune_donnee()

    c1, c2, c3 = st.columns(3)
    source = c1.radio("Source", sorted(regles["source"].unique()), format_func=SOURCES.get, horizontal=True)
    lift_min = c2.slider("Lift minimal", 1.0, float(max(2.0, regles["lift"].max())), 1.0, 0.5)
    conf_min = c3.slider("Confiance minimale", 0.0, 1.0, 0.2, 0.05)
    r = regles[(regles["source"] == source) & (regles["lift"] >= lift_min) & (regles["confiance"] >= conf_min)]

    def libelle(produits):
        return " + ".join("%s (%s)" % (p, nom_produit(p)) if nom_produit(p) else p for p in produits)

    r = r.sort_values(["lift", "confiance"], ascending=False).head(200).copy()
    r["règle"] = ["Qui achète " + libelle(a) + " achète souvent " + libelle(c)
                  for a, c in zip(r["antecedent"], r["consequent"])]
    st.metric("Règles affichées", "%d sur %d" % (len(r), (regles["source"] == source).sum()))
    st.dataframe(r[["règle", "support", "confiance", "lift"]], hide_index=True, width="stretch")
    st.caption("Support : part des paniers qui contiennent tous les produits. Confiance : probabilité d'acheter "
               "B quand on achète A. Lift > 1 : A et B sont achetés ensemble plus souvent que par hasard.")

    st.subheader("Souvent achetés avec…")
    associes = table("produits_associes")
    associes = associes[associes["source"] == source]
    if not associes.empty:
        produit = st.selectbox("Produit", associes["item_id"],
                               format_func=lambda p: "%s  %s" % (p, nom_produit(p)))
        liste = pd.DataFrame(list(associes[associes["item_id"] == produit].iloc[0]["associes"]))
        st.dataframe(avec_noms(liste)[["rang", "item_id", "description", "confiance", "lift"]],
                     hide_index=True, width="stretch")


# ------------------------------------------------------------------ page 3
def page_activite():
    st.header("Activité du site")
    activite, produits = table("activite_quotidienne"), table("produits_populaires")
    if activite.empty or produits.empty:
        return aucune_donnee()

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Interactions", f"{int(activite['nb_evenements'].sum()):,}".replace(",", " "))
    k2.metric("Achats", f"{int(activite['nb_achats'].sum()):,}".replace(",", " "))
    k3.metric("Produits", f"{len(produits):,}".replace(",", " "))
    rr = produits[produits["source"] == "retailrocket"]
    conversion = 100 * rr["nb_achats"].sum() / rr["nb_vues"].sum() if rr["nb_vues"].sum() else None
    k4.metric("Conversion vue → achat (Retailrocket)", "%.2f %%" % conversion if conversion is not None else "—")

    st.subheader("Interactions par jour")
    par_jour = activite.pivot_table(index="jour", columns="source", values="nb_evenements", aggfunc="sum").fillna(0)
    st.bar_chart(par_jour)

    g, d = st.columns(2)
    with g:
        st.subheader("Produits les plus vus")
        top_vus = avec_noms(produits.sort_values("nb_vues", ascending=False).head(10))
        st.dataframe(top_vus[["item_id", "description", "nb_vues", "nb_achats", "taux_conversion"]],
                     hide_index=True, width="stretch")
    with d:
        st.subheader("Produits les plus vendus")
        top_ventes = avec_noms(produits.sort_values("quantite_vendue", ascending=False).head(10))
        st.dataframe(top_ventes[["item_id", "description", "nb_achats", "quantite_vendue", "chiffre_affaires"]],
                     hide_index=True, width="stretch")

    st.subheader("Qualité du modèle ALS (précision@10)")
    metriques = table("metriques_modeles")
    if not metriques.empty:
        lignes = []
        for _, m in metriques[metriques["modele"] == "als"].sort_values("genere_le").iterrows():
            ev = (json.loads(m["metriques"] or "{}").get("evaluation") or {})
            lignes.append({"date": pd.to_datetime(m["genere_le"]).strftime("%d/%m/%Y %H:%M"),
                           "source": m["source"],
                           "ALS": (ev.get("als") or {}).get("precisionAtK"),
                           "référence produits populaires": (ev.get("reference_populaires") or {}).get("precisionAtK"),
                           "clients évalués": ev.get("clients_evalues")})
        st.dataframe(pd.DataFrame(lignes), hide_index=True, width="stretch")
        st.caption("Parmi les 10 produits proposés à un client, part de ceux qu'il a vraiment consultés ou achetés "
                   "sur la période mise de côté pour l'évaluation.")


# ------------------------------------------------------------------ navigation
PAGES = {"Recommandations": page_recommandations, "Paniers fréquents": page_paniers, "Activité": page_activite}
st.sidebar.title("🛒 IL-08")
st.sidebar.caption("Recommandation de produits e-commerce")
choix = st.sidebar.radio("Page", list(PAGES))
if st.sidebar.button("Recharger les données"):
    st.cache_data.clear()
st.sidebar.caption("Données mises à jour chaque nuit par le DAG Airflow reco_quotidien.")
afficher_alertes()
PAGES[choix]()
