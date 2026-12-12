"""
FraudRadar MA - F1 : Generation des donnees synthetiques Mobile Money (Maroc)
==============================================================================
Python pur (aucune dependance). Produit dans data/raw/ :
    ville.csv, client.csv, compte.csv, transaction.csv        -> historique (batch)
    transaction_flux.csv                                       -> 1 journee rejouee en streaming

5 scenarios de fraude sont injectes et etiquetes (is_fraud = 1, type_fraude) :
    PRISE_CONTROLE   : nouvel appareil, autre ville, vidage du solde vers une mule, puis retrait
    FRACTIONNEMENT   : 6-15 transferts juste sous 5 000 MAD vers des mules differentes
    RESEAU_CIRCULAIRE: un anneau de 4-6 comptes qui fait tourner l'argent (A->B->...->A)
    RAFALE           : 8-15 paiements en moins de 10 minutes
    NUIT_MONTANT     : gros transfert entre 1h et 4h vers un beneficiaire nouveau

Usage : python data/generate_data.py [--clients 5000] [--jours 90] [--seed 42]
"""
import argparse
import csv
import math
import os
import random
from datetime import datetime, timedelta, date

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "raw")

VILLES = [  # nom, region, poids population
    ("Casablanca", "Casablanca-Settat", 22), ("Rabat", "Rabat-Sale-Kenitra", 9),
    ("Marrakech", "Marrakech-Safi", 10), ("Fes", "Fes-Meknes", 9),
    ("Tanger", "Tanger-Tetouan-Al Hoceima", 9), ("Agadir", "Souss-Massa", 6),
    ("Meknes", "Fes-Meknes", 5), ("Oujda", "Oriental", 5),
    ("Kenitra", "Rabat-Sale-Kenitra", 5), ("Tetouan", "Tanger-Tetouan-Al Hoceima", 4),
    ("Safi", "Marrakech-Safi", 3), ("El Jadida", "Casablanca-Settat", 3),
    ("Beni Mellal", "Beni Mellal-Khenifra", 3), ("Nador", "Oriental", 3),
    ("Laayoune", "Laayoune-Sakia El Hamra", 2), ("Errachidia", "Draa-Tafilalet", 2),
]
PRENOMS_H = ["Mohamed", "Youssef", "Ahmed", "Omar", "Hamza", "Amine", "Mehdi", "Karim", "Ayoub",
             "Anas", "Ilyas", "Reda", "Hicham", "Rachid", "Said", "Khalid", "Zakaria", "Ismail"]
PRENOMS_F = ["Fatima", "Khadija", "Salma", "Imane", "Sara", "Meryem", "Hajar", "Aya", "Nour",
             "Rihab", "Houda", "Soukaina", "Ghita", "Zineb", "Asmae", "Hiba", "Loubna", "Wiam"]
NOMS = ["Alaoui", "Benali", "El Idrissi", "Tazi", "Bennani", "Chraibi", "Fassi", "Berrada", "Amrani",
        "Ouazzani", "Hakimi", "Zitouni", "Lahlou", "Naciri", "Sebti", "Kettani", "Bouzid", "Moussaoui",
        "Haddad", "Rami", "Ziani", "El Amrani", "Tahiri", "Saidi", "Boukhari", "Filali"]

SEUIL_CONTROLE = 5000.0
DEBUT = datetime(2026, 8, 1)


def lognormal(mu, sigma, lo, hi):
    return round(min(hi, max(lo, random.lognormvariate(mu, sigma))), 2)


def heure_jour():
    """Heure realiste : pic 10h-13h et 17h-21h, tres peu la nuit."""
    poids = [1, 0.5, 0.3, 0.3, 0.4, 1, 2, 4, 6, 8, 9, 10, 10, 9, 8, 8, 9, 10, 10, 10, 9, 7, 5, 3]
    return random.choices(range(24), weights=poids)[0]


def ts(jour, heure=None):
    h = heure_jour() if heure is None else heure
    return DEBUT + timedelta(days=jour, hours=h, minutes=random.randint(0, 59), seconds=random.randint(0, 59))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--clients", type=int, default=5000)
    ap.add_argument("--jours", type=int, default=90)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    random.seed(args.seed)
    os.makedirs(OUT, exist_ok=True)
    jours = args.jours

    # ------------------------------------------------------------------ villes
    villes = [{"id_ville": i + 1, "nom": n, "region": r} for i, (n, r, _) in enumerate(VILLES)]
    poids_villes = [p for _, _, p in VILLES]

    # ------------------------------------------------------------------ clients
    clients = []
    for i in range(1, args.clients + 1):
        sexe = random.choice("HF")
        clients.append({
            "id_client": i,
            "nom": random.choice(NOMS),
            "prenom": random.choice(PRENOMS_H if sexe == "H" else PRENOMS_F),
            "sexe": sexe,
            "date_naissance": date(random.randint(1960, 2006), random.randint(1, 12), random.randint(1, 28)).isoformat(),
            "id_ville": random.choices(range(1, len(VILLES) + 1), weights=poids_villes)[0],
            "segment": random.choices(["STANDARD", "PREMIUM", "JEUNE"], weights=[70, 10, 20])[0],
            "date_inscription": (date(2022, 1, 1) + timedelta(days=random.randint(0, 1600))).isoformat(),
        })

    # ------------------------------------------------------------------ comptes
    comptes = []
    plafond = {"STANDARD": 10000, "PREMIUM": 30000, "JEUNE": 5000}

    def nouveau_compte(id_client, type_compte, ouverture, plaf):
        cid = f"C{len(comptes) + 1:06d}"
        comptes.append({"id_compte": cid, "id_client": id_client, "type_compte": type_compte,
                        "date_ouverture": ouverture, "statut": "ACTIF",
                        "plafond_journalier": plaf, "device_habituel": f"DEV-{random.randint(10**6, 10**7 - 1)}"})
        return cid

    perso = {}
    for c in clients:
        perso[c["id_client"]] = nouveau_compte(c["id_client"], "PARTICULIER", c["date_inscription"], plafond[c["segment"]])
    marchands = [nouveau_compte(random.randint(1, args.clients), "MARCHAND", "2022-03-01", 200000) for _ in range(150)]
    agents = [nouveau_compte(random.randint(1, args.clients), "AGENT", "2022-01-15", 500000) for _ in range(60)]
    facturiers = marchands[:8]  # Lydec, Redal, IAM... (paiement de factures)

    compte_info = {c["id_compte"]: c for c in comptes}
    ville_client = {c["id_client"]: c["id_ville"] for c in clients}
    ville_compte = {c["id_compte"]: ville_client[c["id_client"]] for c in comptes}
    particuliers = [perso[i] for i in sorted(perso)]

    # Mules : comptes recents (ouverts pendant la periode) -> on rajeunit leur date d'ouverture
    mules = random.sample(particuliers, 90)
    for m in mules:
        compte_info[m]["date_ouverture"] = (DEBUT.date() + timedelta(days=random.randint(-20, jours - 30))).isoformat()
    mules_set = set(mules)
    honnetes = [p for p in particuliers if p not in mules_set]

    # Communautes (famille / amis) : les transferts P2P normaux restent dans une communaute de ~30 comptes
    random.shuffle(honnetes)
    communaute, membres = {}, {}
    for k, cid in enumerate(honnetes):
        communaute[cid] = k // 30
        membres.setdefault(k // 30, []).append(cid)
    contacts = {}
    for cid in honnetes:
        pool = [x for x in membres[communaute[cid]] if x != cid]
        contacts[cid] = random.sample(pool, min(len(pool), random.randint(2, 6)))

    # ------------------------------------------------------------------ evenements
    # Chaque evenement : dict avec horodatage, source, dest, type, canal, montant (ou frac), device, ville, fraude
    events = []

    def ev(t, src, dst, typ, montant=None, frac=None, canal=None, device=None, ville=None, fraude=None):
        if canal is None:
            canal = "AGENT" if typ in ("RETRAIT", "DEPOT") else random.choices(["APP", "USSD"], weights=[75, 25])[0]
        src_info = compte_info[src]
        if device is None:
            device = src_info["device_habituel"] if random.random() > 0.02 else f"DEV-{random.randint(10**6, 10**7 - 1)}"
        if ville is None:
            ville = ville_compte[src] if random.random() > 0.05 else random.randint(1, len(VILLES))
        events.append({"t": t, "src": src, "dst": dst, "type": typ, "montant": montant, "frac": frac,
                       "canal": canal, "device": device, "ville": ville, "fraude": fraude})

    def activite_normale(jour_debut, jour_fin):
        for cid in particuliers:
            seg = clients[compte_info[cid]["id_client"] - 1]["segment"]
            taux = {"STANDARD": 0.30, "PREMIUM": 0.55, "JEUNE": 0.25}[seg]
            n = sum(1 for _ in range(jour_fin - jour_debut) if random.random() < taux)
            for _ in range(n):
                j = random.randint(jour_debut, jour_fin - 1)
                t = ts(j)
                typ = random.choices(["TRANSFERT", "PAIEMENT", "RETRAIT", "DEPOT", "FACTURE", "RECHARGE"],
                                     weights=[30, 25, 15, 12, 10, 8])[0]
                if typ == "TRANSFERT":
                    if cid in mules_set:
                        continue  # les mules n'ont pas d'activite P2P normale
                    ev(t, cid, random.choice(contacts[cid]), typ, lognormal(6.2, 0.9, 20, 9000))
                elif typ == "PAIEMENT":
                    ev(t, cid, random.choice(marchands[8:]), typ, lognormal(5.0, 0.9, 5, 6000))
                elif typ == "RETRAIT":
                    ev(t, cid, random.choice(agents), typ, round(random.choice([100, 200, 300, 500, 1000, 1500, 2000]) * 1.0, 2))
                elif typ == "DEPOT":
                    ev(t, random.choice(agents), cid, typ, round(random.choice([200, 500, 1000, 2000, 3000, 5000]) * 1.0, 2))
                elif typ == "FACTURE":
                    ev(t, cid, random.choice(facturiers), typ, lognormal(5.6, 0.5, 50, 2500))
                else:
                    ev(t, cid, facturiers[0], typ, float(random.choice([10, 20, 30, 50, 100, 200])))

    def scenarios_fraude(jour_debut, jour_fin, facteur):
        nb = lambda base: max(1, int(base * facteur))
        # 1) Prise de controle de compte
        for _ in range(nb(300)):
            victime = random.choice(honnetes)
            mule = random.choice(mules)
            t = ts(random.randint(jour_debut, jour_fin - 1))
            device = f"DEV-{random.randint(10**6, 10**7 - 1)}"
            autre_ville = random.choice([v for v in range(1, len(VILLES) + 1) if v != ville_compte[victime]])
            ev(t, victime, mule, "TRANSFERT", frac=random.uniform(0.85, 1.0), canal="APP", device=device,
               ville=autre_ville, fraude="PRISE_CONTROLE")
            ev(t + timedelta(minutes=random.randint(3, 40)), mule, random.choice(agents), "RETRAIT",
               frac=random.uniform(0.9, 1.0), fraude="PRISE_CONTROLE")
        # 2) Fractionnement (smurfing) sous le seuil de controle
        for _ in range(nb(60)):
            fraudeur = random.choice(mules)
            t = ts(random.randint(jour_debut, jour_fin - 1))
            ev(t - timedelta(minutes=30), random.choice(agents), fraudeur, "DEPOT", 80000.0, fraude="FRACTIONNEMENT")
            for k, m in enumerate(random.sample([x for x in mules if x != fraudeur], random.randint(6, 15))):
                ev(t + timedelta(minutes=k * random.randint(5, 25)), fraudeur, m, "TRANSFERT",
                   round(random.uniform(4500, 4990), 2), fraude="FRACTIONNEMENT")
        # 3) Reseaux circulaires (anneaux de mules)
        for _ in range(nb(15)):
            anneau = random.sample(mules, random.randint(4, 6))
            for r in range(random.randint(5, 9)):
                t = ts(random.randint(jour_debut, jour_fin - 1))
                montant = round(random.uniform(2000, 8000), 2)
                ev(t - timedelta(minutes=20), random.choice(agents), anneau[0], "DEPOT", montant, fraude="RESEAU_CIRCULAIRE")
                for k in range(len(anneau)):
                    montant = round(montant * random.uniform(0.96, 0.995), 2)
                    ev(t + timedelta(minutes=10 * k + random.randint(0, 5)), anneau[k], anneau[(k + 1) % len(anneau)],
                       "TRANSFERT", montant, fraude="RESEAU_CIRCULAIRE")
        # 4) Rafales de paiements (carte / identifiants voles)
        for _ in range(nb(70)):
            victime = random.choice(honnetes)
            t = ts(random.randint(jour_debut, jour_fin - 1))
            device = f"DEV-{random.randint(10**6, 10**7 - 1)}"
            for k in range(random.randint(8, 15)):
                ev(t + timedelta(seconds=k * random.randint(15, 45)), victime, random.choice(marchands[8:]), "PAIEMENT",
                   lognormal(5.5, 0.5, 50, 1500), device=device, fraude="RAFALE")
        # 5) Gros transfert de nuit vers un beneficiaire nouveau
        for _ in range(nb(300)):
            victime = random.choice(honnetes)
            t = ts(random.randint(jour_debut, jour_fin - 1), heure=random.randint(1, 4))
            ev(t, victime, random.choice(mules), "TRANSFERT", frac=random.uniform(0.5, 0.8), fraude="NUIT_MONTANT")

    # Historique (batch) + 1 journee supplementaire pour le flux temps reel
    activite_normale(0, jours)
    scenarios_fraude(0, jours, 1.0)
    n_hist = len(events)
    activite_normale(jours, jours + 1)
    scenarios_fraude(jours, jours + 1, 1.0 / jours * 3)  # un peu plus de fraude pour la demo
    for e in events[n_hist:]:
        e["flux"] = True

    # ------------------------------------------------------------------ soldes
    events.sort(key=lambda e: e["t"])
    solde = {}
    for c in comptes:
        if c["type_compte"] == "PARTICULIER":
            solde[c["id_compte"]] = round(random.uniform(300, 15000), 2)
        else:
            solde[c["id_compte"]] = 10_000_000.0
    lignes_hist, lignes_flux = [], []
    for e in events:
        avant = solde[e["src"]]
        if e["frac"] is not None:
            montant = round(avant * e["frac"], 2)
        else:
            montant = e["montant"]
            if montant > avant and compte_info[e["src"]]["type_compte"] == "PARTICULIER":
                if e["fraude"]:
                    montant = round(avant * 0.95, 2)
                else:
                    continue  # transaction refusee (solde insuffisant) : non historisee
        if montant < 1:
            continue
        solde[e["src"]] = round(avant - montant, 2)
        solde[e["dst"]] = round(solde[e["dst"]] + montant, 2)
        ligne = {
            "horodatage": e["t"].strftime("%Y-%m-%d %H:%M:%S"),
            "type_transaction": e["type"], "id_compte_source": e["src"], "id_compte_dest": e["dst"],
            "montant": montant, "canal": e["canal"], "id_ville": e["ville"], "device_id": e["device"],
            "solde_avant": avant, "solde_apres": solde[e["src"]],
            "is_fraud": 1 if e["fraude"] else 0, "type_fraude": e["fraude"] or "",
        }
        (lignes_flux if e.get("flux") else lignes_hist).append(ligne)

    for i, l in enumerate(lignes_hist, 1):
        l["id_transaction"] = f"T{i:07d}"
    for i, l in enumerate(lignes_flux, 1):
        l["id_transaction"] = f"S{i:07d}"

    # ------------------------------------------------------------------ export
    def ecrire(nom, lignes, champs):
        with open(os.path.join(OUT, nom), "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=champs)
            w.writeheader()
            w.writerows(lignes)

    tx_cols = ["id_transaction", "horodatage", "type_transaction", "id_compte_source", "id_compte_dest", "montant",
               "canal", "id_ville", "device_id", "solde_avant", "solde_apres", "is_fraud", "type_fraude"]
    ecrire("ville.csv", villes, ["id_ville", "nom", "region"])
    ecrire("client.csv", clients, list(clients[0].keys()))
    ecrire("compte.csv", comptes, list(comptes[0].keys()))
    ecrire("transaction.csv", lignes_hist, tx_cols)
    ecrire("transaction_flux.csv", lignes_flux, tx_cols)

    nf = sum(l["is_fraud"] for l in lignes_hist)
    print(f"villes={len(villes)} clients={len(clients)} comptes={len(comptes)} (mules={len(mules)})")
    print(f"transactions historiques={len(lignes_hist)} dont fraude={nf} ({100 * nf / len(lignes_hist):.2f} %)")
    print(f"transactions flux temps reel={len(lignes_flux)} dont fraude={sum(l['is_fraud'] for l in lignes_flux)}")
    print(f"fichiers ecrits dans {OUT}")


if __name__ == "__main__":
    main()
