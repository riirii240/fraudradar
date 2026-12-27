"""
FraudRadar MA - F11 + F12 : API de l'interface analyste.
Spark ecrit dans MySQL, l'API lit (et enregistre les decisions de l'analyste).
Lancer :  uvicorn api:app --reload   puis ouvrir http://127.0.0.1:8000
"""
import csv
import io
import os
from typing import Literal

import pymysql
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, Field

import config  # memes identifiants MySQL que Spark (JDBC_USER / JDBC_PASSWORD)

app = FastAPI(title="FraudRadar MA")


# ------------------------------------------------------------------ acces MySQL
def connexion(dictionnaire=True):
    try:
        return pymysql.connect(host="localhost", port=3306,
                               user=config.JDBC_PROPS["user"],
                               password=config.JDBC_PROPS["password"],
                               database="fraudradar", charset="utf8mb4",
                               cursorclass=pymysql.cursors.DictCursor if dictionnaire else pymysql.cursors.Cursor)
    except pymysql.err.OperationalError:
        raise HTTPException(503, "MySQL injoignable : demarrer MySQL dans XAMPP.")


def requete(sql, params=None):
    """Execute une requete SELECT et renvoie une liste de dictionnaires."""
    cnx = connexion()
    try:
        with cnx.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        cnx.close()


def ecrire(sql, params=None):
    """Execute un INSERT et renvoie l'id de la ligne creee."""
    cnx = connexion(dictionnaire=False)
    try:
        with cnx.cursor() as cur:
            cur.execute(sql, params)
        cnx.commit()
        return cur.lastrowid
    finally:
        cnx.close()


# ------------------------------------------------------------------ filtres du tableau de bord
def filtre_transactions(debut=None, fin=None, ville=None, canal=None):
    """WHERE commun a tous les graphiques (periode / ville / canal).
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


def et(where, condition):
    """Ajoute une condition a un WHERE qui existe deja (ou le cree)."""
    return where + (" AND " if where else " WHERE ") + condition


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
        SELECT COUNT(*)                                     AS nb_transactions,
               COALESCE(ROUND(SUM(t.montant), 2), 0)        AS volume_mad,
               COALESCE(SUM(t.is_fraud), 0)                 AS nb_fraudes,
               COALESCE(ROUND(100 * AVG(t.is_fraud), 2), 0) AS taux_fraude_pct
        FROM `transaction` t {where}
    """, params)[0]


@app.get("/kpi/jour")
def kpi_jour(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Activite quotidienne : nombre de transactions et de fraudes par jour."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT DATE(t.horodatage) AS jour, COUNT(*) AS nb_transactions, SUM(t.is_fraud) AS nb_fraudes
        FROM `transaction` t {where}
        GROUP BY DATE(t.horodatage) ORDER BY jour
    """, params)


@app.get("/kpi/heure")
def kpi_heure(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Taux de fraude par heure de la journee (le pic de nuit doit se voir)."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT HOUR(t.horodatage) AS heure, COUNT(*) AS nb_transactions, SUM(t.is_fraud) AS nb_fraudes,
               ROUND(100 * AVG(t.is_fraud), 2) AS taux_fraude_pct
        FROM `transaction` t {where}
        GROUP BY HOUR(t.horodatage) ORDER BY heure
    """, params)


@app.get("/kpi/ville")
def kpi_ville(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Taux de fraude par ville."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT v.nom AS ville, COUNT(*) AS nb_transactions, SUM(t.is_fraud) AS nb_fraudes,
               ROUND(100 * AVG(t.is_fraud), 2) AS taux_fraude_pct
        FROM `transaction` t JOIN ville v ON v.id_ville = t.id_ville {where}
        GROUP BY v.nom ORDER BY taux_fraude_pct DESC
    """, params)


@app.get("/kpi/scenario")
def kpi_scenario(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Nombre et montant des fraudes par scenario."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT t.type_fraude AS scenario, COUNT(*) AS nb_fraudes, ROUND(SUM(t.montant), 2) AS montant_mad
        FROM `transaction` t {et(where, "t.is_fraud = 1")}
        GROUP BY t.type_fraude ORDER BY nb_fraudes DESC
    """, params)


@app.get("/kpi/type")
def kpi_type(debut: str = None, fin: str = None, ville: int = None, canal: str = None):
    """Volume et taux de fraude par type d'operation."""
    where, params = filtre_transactions(debut, fin, ville, canal)
    return requete(f"""
        SELECT t.type_transaction AS type, COUNT(*) AS nb_transactions, SUM(t.is_fraud) AS nb_fraudes,
               ROUND(100 * AVG(t.is_fraud), 2) AS taux_fraude_pct
        FROM `transaction` t {where}
        GROUP BY t.type_transaction ORDER BY nb_fraudes DESC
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
    """Filtres de l'ecran Alertes : source, niveau, statut de decision."""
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
    """Fiche detaillee : transaction, regles, score ML, 10 dernieres transactions du compte."""
    lignes = requete(f"""SELECT {COLONNES_ALERTE}, t.device_id, t.solde_avant, t.solde_apres
                         {BASE_ALERTES} WHERE a.id_alerte = %s""", [id_alerte])
    if not lignes:
        raise HTTPException(404, "Alerte introuvable")
    alerte = lignes[0]
    alerte["regles"] = [r for r in alerte["regle"].split("|") if r]

    # probabilite du Random Forest (score_ml ne couvre que la periode de test)
    ml = requete("SELECT proba_fraude FROM score_ml WHERE id_transaction = %s", [alerte["id_transaction"]])
    alerte["proba_ml"] = ml[0]["proba_fraude"] if ml else None

    # la verite terrain (is_fraud) n'est volontairement PAS envoyee : l'analyste juge lui-meme
    alerte["historique"] = requete("""
        SELECT id_transaction, horodatage, type_transaction, id_compte_dest, montant, canal
        FROM `transaction` WHERE id_compte_source = %s
        ORDER BY horodatage DESC LIMIT 10""", [alerte["compte"]])
    alerte["decisions"] = requete("""
        SELECT decision, commentaire, date_decision FROM decision_alerte
        WHERE id_alerte = %s ORDER BY id_decision DESC""", [id_alerte])
    return alerte


# ------------------------------------------------------------------ decisions (F12)
class Decision(BaseModel):
    """Corps de la requete POST : seules ces 3 decisions sont acceptees."""
    decision: Literal["CONFIRMEE", "REJETEE", "A_VERIFIER"]
    commentaire: str = Field("", max_length=255)


@app.post("/alertes/{id_alerte}/decision")
def decider(id_alerte: int, d: Decision):
    """Confirmer, rejeter ou mettre en verification une alerte.
    Chaque decision est une nouvelle ligne horodatee (tracabilite) : on ne modifie jamais l'ancienne."""
    if not requete("SELECT 1 FROM alerte WHERE id_alerte = %s", [id_alerte]):
        raise HTTPException(404, "Alerte introuvable")
    nouvel_id = ecrire("INSERT INTO decision_alerte (id_alerte, decision, commentaire) VALUES (%s, %s, %s)",
                       [id_alerte, d.decision, d.commentaire.strip() or None])
    return {"id_decision": nouvel_id, "id_alerte": id_alerte, "decision": d.decision}


@app.get("/decisions/stats")
def stats_decisions():
    """Precision reelle = confirmees / (confirmees + rejetees).
    Seule la DERNIERE decision de chaque alerte compte ; 'A verifier' n'est pas encore une decision."""
    lignes = requete("""
        SELECT d.decision, COUNT(*) AS n
        FROM decision_alerte d
        WHERE d.id_decision = (SELECT MAX(x.id_decision) FROM decision_alerte x
                               WHERE x.id_alerte = d.id_alerte)
        GROUP BY d.decision""")
    n = {l["decision"]: l["n"] for l in lignes}
    confirmees, rejetees = n.get("CONFIRMEE", 0), n.get("REJETEE", 0)
    decidees = confirmees + rejetees
    return {"confirmees": confirmees, "rejetees": rejetees, "a_verifier": n.get("A_VERIFIER", 0),
            "decidees": decidees,
            "precision_reelle": round(confirmees / decidees, 4) if decidees else None}


# ------------------------------------------------------------------ performance
def table_existe(nom):
    return bool(requete("SHOW TABLES LIKE %s", [nom]))


def lire_csv(nom):
    """Tableaux ecrits par le notebook 09 (tache C) dans rapport/tableaux/."""
    chemin = os.path.join(config.ROOT, "rapport", "tableaux", nom)
    if not os.path.exists(chemin):
        return []
    with open(chemin, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def f1(precision, rappel):
    return round(2 * precision * rappel / (precision + rappel), 4) if precision + rappel else 0.0


@app.get("/performance")
def performance():
    """Comparaison regles / regression logistique / Random Forest / GBT / streaming."""
    detecteurs = []

    # 1) regles metier, evaluees sur tout l'historique (table du notebook 04)
    if table_existe("eval_regles"):
        for r in requete("SELECT * FROM eval_regles"):
            p, rap = round(float(r["precision_pct"] or 0) / 100, 4), round(float(r["rappel_pct"] or 0) / 100, 4)
            detecteurs.append({"nom": r["regle"], "type": "Règles", "seuil": None,
                               "precision": p, "rappel": rap, "f1": f1(p, rap), "auc_pr": None})

    # 2) modeles MLlib, evalues sur la periode de test (09 si lance, sinon 07)
    table = "eval_comparaison" if table_existe("eval_comparaison") else "eval_modeles"
    if table_existe(table):
        for m in requete(f"SELECT modele, seuil, auc_pr, `precision`, rappel FROM {table} ORDER BY modele, seuil"):
            p, rap = float(m["precision"]), float(m["rappel"])
            detecteurs.append({"nom": m["modele"], "type": "Modèle", "seuil": float(m["seuil"]),
                               "precision": p, "rappel": rap, "f1": f1(p, rap), "auc_pr": float(m["auc_pr"])})

    # 3) streaming : calcule sur les alertes reellement ecrites par le notebook 06
    flux = requete("""SELECT COUNT(*) AS alertes, COALESCE(SUM(t.is_fraud), 0) AS vp
                      FROM (SELECT DISTINCT id_transaction FROM alerte WHERE source = 'STREAMING') a
                      JOIN `transaction` t ON t.id_transaction = a.id_transaction""")[0]
    fraudes = requete("SELECT COALESCE(SUM(is_fraud), 0) AS n FROM `transaction` "
                      "WHERE id_transaction LIKE 'S%%'")[0]["n"]
    if flux["alertes"] and fraudes:
        p, rap = int(flux["vp"]) / flux["alertes"], int(flux["vp"]) / int(fraudes)
        detecteurs.append({"nom": "Streaming (règles + RF)", "type": "Temps réel", "seuil": 0.5,
                           "precision": round(p, 4), "rappel": round(rap, 4), "f1": f1(p, rap), "auc_pr": None})

    courbes = {}
    for l in lire_csv("seuils.csv"):
        courbes.setdefault(l["modele"], []).append(
            {"seuil": float(l["seuil"]), "precision": float(l["precision"]), "rappel": float(l["rappel"])})
    importances = [{"variable": l[""], "RandomForest": float(l["RandomForest"]), "GBT": float(l["GBT"])}
                   for l in lire_csv("importance_variables.csv")][:10]
    streaming = {l["mesure"]: l["valeur"] for l in lire_csv("streaming.csv")}
    return {"detecteurs": detecteurs, "courbes": courbes, "importances": importances, "streaming": streaming}


@app.get("/performance/matrice")
def matrice(seuil: float = 0.5):
    """Matrice de confusion du Random Forest (table score_ml, periode de test) pour un seuil donne."""
    if not table_existe("score_ml"):
        raise HTTPException(404, "Table score_ml absente : executer 07_mllib_modele.")
    seuil = min(max(seuil, 0.0), 1.0)
    m = requete("""SELECT SUM(proba_fraude >= %s AND is_fraud = 1) AS tp,
                          SUM(proba_fraude >= %s AND is_fraud = 0) AS fp,
                          SUM(proba_fraude <  %s AND is_fraud = 1) AS fn,
                          SUM(proba_fraude <  %s AND is_fraud = 0) AS tn
                   FROM score_ml""", [seuil] * 4)[0]
    tp, fp, fn, tn = (int(m[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    jours = requete("""SELECT COUNT(DISTINCT DATE(t.horodatage)) AS n FROM score_ml s
                       JOIN `transaction` t ON t.id_transaction = s.id_transaction""")[0]["n"] or 1
    p, rap = tp / max(tp + fp, 1), tp / max(tp + fn, 1)
    return {"seuil": seuil, "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": round(p, 4), "rappel": round(rap, 4), "f1": f1(p, rap),
            "alertes_par_jour": round((tp + fp) / jours, 1), "nb_jours": jours}


# ------------------------------------------------------------------ reseau de comptes
@app.get("/reseau")
def reseau(mode: str = "top", n: int = 60, reseau: str = None):
    """Graphe des transferts entre comptes.
    mode=top     : les n comptes au score graphe le plus eleve (PageRank + transit rapide, notebook 08)
    mode=transit : un reseau de transit rapide (A -> B -> C en moins d'1 h) trouve par le notebook 08"""
    if not table_existe("score_graphe"):
        raise HTTPException(404, "Table score_graphe absente : executer 08_graphe.")
    reseaux = requete("""SELECT reseau, taille_reseau, ROUND(MAX(pagerank), 4) AS pagerank_max
                         FROM score_graphe WHERE reseau IS NOT NULL
                         GROUP BY reseau, taille_reseau ORDER BY taille_reseau DESC""")
    colonnes = "id_compte, pagerank, degre_entrant, degre_sortant, score_graphe, taille_reseau"
    if mode == "transit":
        reseau = reseau or (reseaux[0]["reseau"] if reseaux else None)
        noeuds = requete(f"SELECT {colonnes} FROM score_graphe WHERE reseau = %s ORDER BY pagerank DESC", [reseau])
    else:
        n = max(10, min(n, 150))
        noeuds = requete(f"SELECT {colonnes} FROM score_graphe ORDER BY score_graphe DESC, pagerank DESC LIMIT %s", [n])

    aretes = []
    if noeuds:
        ids = [x["id_compte"] for x in noeuds]
        marques = ",".join(["%s"] * len(ids))
        aretes = requete(f"""SELECT id_compte_source AS source, id_compte_dest AS dest,
                                    COUNT(*) AS nb, ROUND(SUM(montant), 2) AS montant
                             FROM `transaction`
                             WHERE type_transaction = 'TRANSFERT'
                               AND id_compte_source IN ({marques}) AND id_compte_dest IN ({marques})
                             GROUP BY id_compte_source, id_compte_dest""", ids + ids)
    return {"reseaux": reseaux, "mode": mode, "reseau": reseau, "noeuds": noeuds, "aretes": aretes}


@app.get("/reseau/compte/{id_compte}")
def compte(id_compte: str):
    """Fiche d'un compte (clic sur un noeud du graphe)."""
    lignes = requete("""SELECT c.id_compte, c.type_compte, c.date_ouverture, c.statut, c.plafond_journalier,
                               cl.segment, v.nom AS ville, g.pagerank, g.degre_entrant, g.degre_sortant,
                               g.score_graphe, g.taille_reseau
                        FROM compte c JOIN client cl ON cl.id_client = c.id_client
                        LEFT JOIN ville v ON v.id_ville = cl.id_ville
                        LEFT JOIN score_graphe g ON g.id_compte = c.id_compte
                        WHERE c.id_compte = %s""", [id_compte])
    if not lignes:
        raise HTTPException(404, "Compte introuvable")
    fiche = lignes[0]
    fiche["flux"] = requete("""
        SELECT SUM(id_compte_source = %s) AS nb_emis, ROUND(SUM(CASE WHEN id_compte_source = %s THEN montant END), 2) AS montant_emis,
               SUM(id_compte_dest = %s)   AS nb_recus, ROUND(SUM(CASE WHEN id_compte_dest = %s THEN montant END), 2) AS montant_recu
        FROM `transaction` WHERE id_compte_source = %s OR id_compte_dest = %s""", [id_compte] * 6)[0]
    fiche["nb_alertes"] = requete("""SELECT COUNT(*) AS n FROM alerte a JOIN `transaction` t
                                     ON t.id_transaction = a.id_transaction
                                     WHERE t.id_compte_source = %s""", [id_compte])[0]["n"]
    fiche["derniers"] = requete("""
        SELECT horodatage, type_transaction, id_compte_source, id_compte_dest, montant
        FROM `transaction` WHERE id_compte_source = %s OR id_compte_dest = %s
        ORDER BY horodatage DESC LIMIT 8""", [id_compte, id_compte])
    return fiche


# ------------------------------------------------------------------ export CSV
@app.get("/export/alertes.csv")
def export_alertes(source: str = None, niveau: str = None, statut: str = None):
    """Export des alertes filtrees (memes filtres que l'ecran Alertes), lisible dans Excel."""
    where, params = filtre_alertes(source, niveau, statut)
    lignes = requete(f"SELECT {COLONNES_ALERTE} {BASE_ALERTES} {where} "
                     f"ORDER BY a.date_alerte DESC, a.id_alerte DESC LIMIT 20000", params)
    tampon = io.StringIO()
    colonnes = ["id_alerte", "date_alerte", "source", "niveau", "score", "regle", "id_transaction", "horodatage",
                "compte", "id_compte_dest", "type", "montant", "ville", "canal", "decision", "commentaire"]
    ecrivain = csv.DictWriter(tampon, fieldnames=colonnes, delimiter=";", extrasaction="ignore")
    ecrivain.writeheader()
    for l in lignes:
        # un texte commencant par = + - @ serait execute comme une formule par Excel
        ligne = {}
        for k, v in l.items():
            if isinstance(v, str) and v[:1] in "=+-@":
                v = "'" + v
            elif isinstance(v, float):
                v = str(v).replace(".", ",")      # virgule decimale : Excel en francais lit un nombre
            ligne[k] = v
        ecrivain.writerow(ligne)
    return Response("\ufeff" + tampon.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": "attachment; filename=alertes_fraudradar.csv"})


# ------------------------------------------------------------------ page web
@app.get("/")
def accueil():
    """Sert l'interface web (une seule page HTML)."""
    return FileResponse(os.path.join(config.ROOT, "web", "index.html"))
