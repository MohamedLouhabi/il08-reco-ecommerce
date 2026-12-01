# -*- coding: utf-8 -*-
"""Lecture des deux jeux de données et conversion vers le format commun du topic « interactions ».

Chaque ligne d'origine donne soit un message valide, soit un rejet avec sa raison.
"""
import hashlib
import math
import os
from datetime import datetime, timezone

import pandas as pd

RETAILROCKET = "retailrocket"
ONLINE_RETAIL = "online_retail"

# Retailrocket utilise « transaction » ; on garde un seul nom pour les achats des deux sources.
TYPES_RETAILROCKET = {"view": "view", "addtocart": "addtocart", "transaction": "purchase"}


def _vide(v):
    return v is None or (isinstance(v, float) and math.isnan(v)) or str(v).strip() == ""


def _texte(v):
    """Texte propre : '12346.0' (lu comme float par pandas) devient '12346'."""
    if _vide(v):
        return None
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return str(v).strip()


def event_id(source, *champs):
    """Identifiant stable : la même ligne d'origine donne toujours le même id (clé d'upsert Hudi)."""
    brut = "|".join([source] + ["" if c is None else str(c) for c in champs])
    return hashlib.sha1(brut.encode("utf-8")).hexdigest()[:24]


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def maintenant():
    return _iso(datetime.now(timezone.utc))


# ---------------------------------------------------------------- Retailrocket

def convertir_retailrocket(ligne):
    """ligne : dict avec timestamp (ms), visitorid, event, itemid, transactionid.
    Retourne (message, None) ou (None, raison)."""
    visiteur, item, evenement = _texte(ligne.get("visitorid")), _texte(ligne.get("itemid")), _texte(ligne.get("event"))
    if visiteur is None:
        return None, "visitorid manquant"
    if item is None:
        return None, "itemid manquant"
    if evenement not in TYPES_RETAILROCKET:
        return None, "type d'événement inconnu : %s" % evenement
    try:
        ts = datetime.fromtimestamp(int(float(ligne.get("timestamp"))) / 1000, tz=timezone.utc)
    except (TypeError, ValueError):
        return None, "timestamp invalide"
    transaction = _texte(ligne.get("transactionid"))
    return {
        "event_id": event_id(RETAILROCKET, ligne.get("timestamp"), visiteur, evenement, item, transaction),
        "source": RETAILROCKET,
        "event_type": TYPES_RETAILROCKET[evenement],
        "user_id": "rr_" + visiteur,
        "item_id": "rr_" + item,
        "event_time": _iso(ts),
        "order_id": ("rr_" + transaction) if transaction else None,
        "quantity": 1,
        "price": None,
        "country": None,
    }, None


def lire_retailrocket(chemin, limite=None):
    """Lit events.csv et le renvoie trié par date (le fichier Kaggle ne l'est pas)."""
    df = pd.read_csv(chemin, dtype={"visitorid": "string", "itemid": "string",
                                    "event": "string", "transactionid": "string"},
                     nrows=limite)
    df = df.sort_values("timestamp", kind="stable")
    for ligne in df.to_dict("records"):
        ligne = {k: (None if pd.isna(v) else v) for k, v in ligne.items()}
        yield ligne, convertir_retailrocket(ligne)


# ------------------------------------------------------------ Online Retail II

COLONNES_OR = {"Invoice", "StockCode", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"}


def convertir_online_retail(ligne):
    """ligne : dict avec les colonnes du fichier UCI (Invoice, StockCode, Quantity, InvoiceDate, Price,
    Customer ID, Country). Chaque ligne de facture devient un achat."""
    facture, produit, client = _texte(ligne.get("Invoice")), _texte(ligne.get("StockCode")), _texte(ligne.get("Customer ID"))
    if facture is None:
        return None, "Invoice manquant"
    if facture.upper().startswith("C"):
        return None, "facture annulée"
    if client is None:
        return None, "client absent"
    if produit is None:
        return None, "StockCode manquant"
    try:
        quantite = int(float(ligne.get("Quantity")))
        prix = float(ligne.get("Price"))
    except (TypeError, ValueError):
        return None, "quantité ou prix illisible"
    if quantite <= 0:
        return None, "quantité négative ou nulle"
    if prix <= 0:
        return None, "prix négatif ou nul"
    try:
        date = pd.Timestamp(ligne.get("InvoiceDate"))
        if pd.isna(date):
            raise ValueError
    except (TypeError, ValueError):
        return None, "InvoiceDate invalide"
    # le fichier ne donne pas de fuseau : on considère l'heure de Londres comme UTC
    date = date.to_pydatetime().replace(tzinfo=timezone.utc)
    pays = _texte(ligne.get("Country"))
    return {
        "event_id": event_id(ONLINE_RETAIL, facture, produit, quantite, ligne.get("InvoiceDate"), prix, client),
        "source": ONLINE_RETAIL,
        "event_type": "purchase",
        "user_id": "or_" + client,
        "item_id": "or_" + produit.upper(),
        "event_time": _iso(date),
        "order_id": "or_" + facture,
        "quantity": quantite,
        "price": round(prix, 2),
        "country": pays,
    }, None


def lire_online_retail(chemin, limite=None):
    """Accepte le .xlsx de l'UCI (deux feuilles) ou un .csv avec les mêmes colonnes."""
    if chemin.lower().endswith((".xlsx", ".xls")):
        feuilles = pd.read_excel(chemin, sheet_name=None, dtype={"Invoice": str, "StockCode": str})
        df = pd.concat(feuilles.values(), ignore_index=True)
        if limite:
            df = df.head(limite)
    else:
        df = pd.read_csv(chemin, dtype={"Invoice": str, "StockCode": str}, nrows=limite, encoding_errors="replace")
    manquantes = COLONNES_OR - set(df.columns)
    if manquantes:
        raise ValueError("colonnes absentes dans %s : %s" % (chemin, sorted(manquantes)))
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")
    df = df.sort_values("InvoiceDate", kind="stable", na_position="first")
    for ligne in df.to_dict("records"):
        ligne = {k: (None if (not isinstance(v, str) and pd.isna(v)) else v) for k, v in ligne.items()}
        if ligne.get("InvoiceDate") is not None:
            ligne["InvoiceDate"] = ligne["InvoiceDate"].isoformat()
        yield ligne, convertir_online_retail(ligne)


def trouver_fichier(dossier, noms):
    for nom in noms:
        chemin = os.path.join(dossier, nom)
        if os.path.exists(chemin):
            return chemin
    return None


FICHIERS = {
    RETAILROCKET: ["events.csv", "retailrocket/events.csv"],
    ONLINE_RETAIL: ["online_retail_II.csv", "online_retail_II.xlsx",
                    "online_retail/online_retail_II.csv", "online_retail/online_retail_II.xlsx"],
}
LECTEURS = {RETAILROCKET: lire_retailrocket, ONLINE_RETAIL: lire_online_retail}
