"""
FraudRadar MA - F11 + F12 : API de l'interface analyste.
Spark ecrit dans MySQL, l'API lit (et enregistre les decisions de l'analyste).
Lancer :  uvicorn api:app --reload   puis ouvrir http://localhost:8000/docs
"""
import pymysql
from fastapi import FastAPI, HTTPException
from typing import Literal
from pydantic import BaseModel, Field

import config  # memes identifiants MySQL que Spark (JDBC_USER / JDBC_PASSWORD)

app = FastAPI(title="FraudRadar MA")


# ------------------------------------------------------------------ acces MySQL
def requete(sql, params=None):
    """Execute une requete SELECT et renvoie une liste de dictionnaires."""
    try:
        cnx = pymysql.connect(host="localhost", port=3306,
                              user=config.JDBC_PROPS["user"],
                              password=config.JDBC_PROPS["password"],
                              database="fraudradar", charset="utf8mb4",
                              cursorclass=pymysql.cursors.DictCursor)
    except pymysql.err.OperationalError:
        raise HTTPException(503, "MySQL injoignable : demarrer MySQL dans XAMPP.")
    try:
        with cnx.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        cnx.close()


def filtre_transactions(debut=None, fin=None, ville=None, canal=None):
    """Construit le WHERE commun a tous les ecrans (filtres periode / ville / canal).
    Les valeurs passent en parametres (%s) : pas d'injection SQL possible."""
    conditions, params = [], []
    if debut:
        conditions.append("t.horodatage >= %s")
        params.append(debut)
    if fin:
        conditions.append("t.horodatage < %s + INTERVAL 1 DAY")   # fin incluse
        params.append(fin)
    if ville:
        conditions.append("t.id_ville = %s")
        params.append(ville)
    if canal:
        conditions.append("t.canal = %s")
        params.append(canal)
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    return where, params


# ------------------------------------------------------------------ routes
@app.get("/filtres")
def filtres():
    """Valeurs possibles des listes deroulantes de l'interface."""
    return {
        "villes": requete("SELECT id_ville, nom FROM ville ORDER BY nom"),
        "canaux": [r["canal"] for r in requete("SELECT DISTINCT canal FROM `transaction` ORDER BY canal")],
        "periode": requete("SELECT DATE(MIN(horodatage)) AS debut, DATE(MAX(horodatage)) AS fin "
                           "FROM `transaction`")[0],
    }


@app.get("/kpi")
def kpi(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Les 4 cartes du tableau de bord : transactions, volume, fraudes, taux."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT COUNT(*)                                 AS nb_transactions,
               COALESCE(ROUND(SUM(t.montant), 2), 0)    AS volume_mad,
               COALESCE(SUM(t.is_fraud), 0)             AS nb_fraudes,
               COALESCE(ROUND(100 * AVG(t.is_fraud), 2), 0) AS taux_fraude_pct
        FROM `transaction` t {where}
    """, params)[0]

def et(where, condition):
    """Ajoute une condition a un WHERE qui existe deja (ou le cree)."""
    return where + (" AND " if where else " WHERE ") + condition


@app.get("/kpi/jour")
def kpi_jour(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Activite quotidienne : nombre de transactions et de fraudes par jour."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT DATE(t.horodatage) AS jour,
               COUNT(*)           AS nb_transactions,
               SUM(t.is_fraud)    AS nb_fraudes
        FROM `transaction` t {where}
        GROUP BY DATE(t.horodatage)
        ORDER BY jour
    """, params)


@app.get("/kpi/heure")
def kpi_heure(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Taux de fraude par heure de la journee (le pic de nuit doit se voir)."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT HOUR(t.horodatage)                AS heure,
               COUNT(*)                          AS nb_transactions,
               SUM(t.is_fraud)                   AS nb_fraudes,
               ROUND(100 * AVG(t.is_fraud), 2)   AS taux_fraude_pct
        FROM `transaction` t {where}
        GROUP BY HOUR(t.horodatage)
        ORDER BY heure
    """, params)


@app.get("/kpi/ville")
def kpi_ville(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Taux de fraude par ville."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT v.nom                             AS ville,
               COUNT(*)                          AS nb_transactions,
               SUM(t.is_fraud)                   AS nb_fraudes,
               ROUND(100 * AVG(t.is_fraud), 2)   AS taux_fraude_pct
        FROM `transaction` t JOIN ville v ON v.id_ville = t.id_ville {where}
        GROUP BY v.nom
        ORDER BY taux_fraude_pct DESC
    """, params)


@app.get("/kpi/scenario")
def kpi_scenario(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Nombre et montant des fraudes par scenario (prise de controle, mules...)."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT t.type_fraude                     AS scenario,
               COUNT(*)                          AS nb_fraudes,
               ROUND(SUM(t.montant), 2)          AS montant_mad
        FROM `transaction` t {et(where, "t.is_fraud = 1")}
        GROUP BY t.type_fraude
        ORDER BY nb_fraudes DESC
    """, params)

@app.get("/kpi/type")
def kpi_type(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Volume et taux de fraude par type d'operation (transfert, retrait...)."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT t.type_transaction                AS type,
               COUNT(*)                          AS nb_transactions,
               SUM(t.is_fraud)                   AS nb_fraudes,
               ROUND(100 * AVG(t.is_fraud), 2)   AS taux_fraude_pct
        FROM `transaction` t {where}
        GROUP BY t.type_transaction
        ORDER BY nb_fraudes DESC
    """, params)

# ------------------------------------------------------------------ alertes
# Score ramene entre 0 et 1 : en batch, a.score = nombre de regles (1 a 5)
RISQUE = "LEAST(CASE WHEN a.source = 'BATCH_REGLES' THEN a.score / 4 ELSE a.score END, 1)"
NIVEAU = f"""CASE WHEN {RISQUE} >= 0.75 THEN 'ELEVE'
                  WHEN {RISQUE} >= 0.5  THEN 'MOYEN' ELSE 'FAIBLE' END"""

# alerte + transaction + ville + DERNIERE decision de l'analyste (les anciennes restent en base)
BASE_ALERTES = """
    FROM alerte a
    JOIN `transaction` t ON t.id_transaction = a.id_transaction
    LEFT JOIN ville v ON v.id_ville = t.id_ville
    LEFT JOIN decision_alerte d ON d.id_decision =
        (SELECT MAX(x.id_decision) FROM decision_alerte x WHERE x.id_alerte = a.id_alerte)
"""
COLONNES_ALERTE = f"""
    a.id_alerte, a.id_transaction, a.date_alerte, a.source, a.regle,
    ROUND({RISQUE}, 4) AS score, {NIVEAU} AS niveau,
    t.horodatage, t.id_compte_source AS compte, t.id_compte_dest, t.type_transaction AS type,
    t.montant, v.nom AS ville, t.canal,
    d.decision, d.commentaire
"""


def filtre_alertes(source=None, niveau=None, statut=None):
    """Filtres de l'ecran Alertes : source (STREAMING / BATCH_REGLES), niveau, statut de decision."""
    conditions, params = [], []
    if source:
        conditions.append("a.source = %s")
        params.append(source)
    if niveau:
        conditions.append(f"({NIVEAU}) = %s")
        params.append(niveau)
    if statut == "A_TRAITER":                 # aucune decision encore
        conditions.append("d.decision IS NULL")
    elif statut:                              # CONFIRMEE / REJETEE / A_VERIFIER
        conditions.append("d.decision = %s")
        params.append(statut)
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    return where, params


@app.get("/alertes")
def alertes(source: str = None, niveau: str = None, statut: str = None,
            tri: str = "date", limit: int = 100):
    """Dernieres alertes (les plus recentes en haut), avec filtres."""
    where, params = filtre_alertes(source, niveau, statut)
    ordre = "score DESC, a.date_alerte DESC" if tri == "score" else "a.date_alerte DESC, a.id_alerte DESC"
    limit = max(1, min(limit, 500))
    total = requete(f"SELECT COUNT(*) AS n {BASE_ALERTES} {where}", params)[0]["n"]
    lignes = requete(f"SELECT {COLONNES_ALERTE} {BASE_ALERTES} {where} ORDER BY {ordre} LIMIT %s",
                     params + [limit])
    return {"total": total, "alertes": lignes}


@app.get("/alertes/{id_alerte}")
def detail_alerte(id_alerte: int):
    """Fiche detaillee : transaction, regles declenchees, score ML, 10 dernieres transactions du compte."""
    lignes = requete(f"""SELECT {COLONNES_ALERTE}, t.device_id, t.solde_avant, t.solde_apres
                         {BASE_ALERTES} WHERE a.id_alerte = %s""", [id_alerte])
    if not lignes:
        raise HTTPException(404, "Alerte introuvable")
    alerte = lignes[0]
    alerte["regles"] = [r for r in alerte["regle"].split("|") if r]

    # probabilite du Random Forest (score_ml ne couvre que la periode de test)
    ml = requete("SELECT proba_fraude FROM score_ml WHERE id_transaction = %s", [alerte["id_transaction"]])
    alerte["proba_ml"] = ml[0]["proba_fraude"] if ml else None

    # la verite terrain (is_fraud) n'est volontairement PAS envoyee : l'analyste doit juger lui-meme
    alerte["historique"] = requete("""
        SELECT id_transaction, horodatage, type_transaction, id_compte_dest, montant, canal
        FROM `transaction` WHERE id_compte_source = %s
        ORDER BY horodatage DESC LIMIT 10""", [alerte["compte"]])
    alerte["decisions"] = requete("""
        SELECT decision, commentaire, date_decision FROM decision_alerte
        WHERE id_alerte = %s ORDER BY id_decision DESC""", [id_alerte])
    return alerte

# ------------------------------------------------------------------ decisions (F12)



def ecrire(sql, params=None):
    """Execute un INSERT / UPDATE et renvoie l'id de la ligne creee."""
    try:
        cnx = pymysql.connect(host="localhost", port=3306,
                              user=config.JDBC_PROPS["user"],
                              password=config.JDBC_PROPS["password"],
                              database="fraudradar", charset="utf8mb4")
    except pymysql.err.OperationalError:
        raise HTTPException(503, "MySQL injoignable : demarrer MySQL dans XAMPP.")
    try:
        with cnx.cursor() as cur:
            cur.execute(sql, params)
        cnx.commit()
        return cur.lastrowid
    finally:
        cnx.close()


class Decision(BaseModel):
    """Corps de la requete POST : seules ces 3 decisions sont acceptees."""
    decision: Literal["CONFIRMEE", "REJETEE", "A_VERIFIER"]
    commentaire: str = Field("", max_length=255)


@app.post("/alertes/{id_alerte}/decision")
def decider(id_alerte: int, d: Decision):
    """L'analyste confirme, rejette ou met en verification une alerte.
    Chaque decision est une nouvelle ligne horodatee (tracabilite) : on ne modifie jamais l'ancienne."""
    if not requete("SELECT 1 FROM alerte WHERE id_alerte = %s", [id_alerte]):
        raise HTTPException(404, "Alerte introuvable")
    nouvel_id = ecrire("INSERT INTO decision_alerte (id_alerte, decision, commentaire) VALUES (%s, %s, %s)",
                       [id_alerte, d.decision, d.commentaire.strip() or None])
    return {"id_decision": nouvel_id, "id_alerte": id_alerte, "decision": d.decision}


@app.get("/decisions/stats")
def stats_decisions():
    """Precision reelle = confirmees / (confirmees + rejetees).
    On compte seulement la DERNIERE decision de chaque alerte ; 'A verifier' n'est pas encore une decision."""
    lignes = requete("""
        SELECT d.decision, COUNT(*) AS n
        FROM decision_alerte d
        WHERE d.id_decision = (SELECT MAX(x.id_decision) FROM decision_alerte x
                               WHERE x.id_alerte = d.id_alerte)
        GROUP BY d.decision""")
    n = {l["decision"]: l["n"] for l in lignes}
    confirmees, rejetees = n.get("CONFIRMEE", 0), n.get("REJETEE", 0)
    decidees = confirmees + rejetees
    return {
        "confirmees": confirmees,
        "rejetees": rejetees,
        "a_verifier": n.get("A_VERIFIER", 0),
        "decidees": decidees,
        "precision_reelle": round(confirmees / decidees, 4) if decidees else None,
    }