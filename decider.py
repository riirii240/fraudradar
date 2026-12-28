"""Prend 20 decisions avec la methode de l'analyste, en passant par l'API (comme les boutons).
N'utilise que ce que l'interface affiche (regles, score, source), jamais la vraie etiquette."""
import json
import urllib.request

API = "http://127.0.0.1:8000"


def lire(url):
    return json.load(urllib.request.urlopen(API + url))


def decider(id_alerte, decision, commentaire):
    corps = json.dumps({"decision": decision, "commentaire": commentaire}).encode()
    req = urllib.request.Request(f"{API}/alertes/{id_alerte}/decision", corps, {"Content-Type": "application/json"})
    urllib.request.urlopen(req)


def regles(a):
    return [r for r in a["regle"].split("|") if r]


# Serie 1 : 2 regles ou plus (le modele ML compte comme une regle) et score >= 80 % -> Confirmer
a_confirmer = [a for a in lire("/alertes?tri=score&statut=A_TRAITER&limit=200")["alertes"]
               if len(regles(a)) >= 2 and a["score"] >= 0.8][:10]
for a in a_confirmer:
    decider(a["id_alerte"], "CONFIRMEE", "plusieurs regles et score eleve : " + " + ".join(regles(a)))

# Serie 2 : temps reel, niveau faible, seule regle = montant hors profil ou nuit -> Rejeter
a_rejeter = [a for a in lire("/alertes?source=STREAMING&niveau=FAIBLE&statut=A_TRAITER&limit=200")["alertes"]
             if regles(a) in (["R1_MONTANT_HORS_PROFIL"], ["R5_NUIT_MONTANT"])][:10]
for a in a_rejeter:
    decider(a["id_alerte"], "REJETEE", "une seule regle faible, modele RF bas")

print(f"{len(a_confirmer)} confirmees, {len(a_rejeter)} rejetees")
print(lire("/decisions/stats"))