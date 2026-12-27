"""
FraudRadar MA - F11 + F12 : API de l'interface analyste.
Spark ecrit dans MySQL, l'API lit (et enregistre les decisions de l'analyste).
Lancer :  uvicorn api:app --reload   puis ouvrir http://localhost:8000/docs
"""
import pymysql
from fastapi import FastAPI, HTTPException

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