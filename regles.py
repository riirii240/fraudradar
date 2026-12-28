"""
FraudRadar MA - COUCHE 2 du moteur : regles metier ancrees dans les textes marocains.

Memes regles en batch (04, 11) et en streaming (06). Chaque regle est une colonne 0/1 ; 'regles' liste les
regles declenchees ; 'nb_regles' les compte. Le modele ML (couche 1) ne connait pas le droit marocain :
la conformite vit ici, avec pour chaque regle son texte de reference et la nature de son seuil.

IMPORTANT : la loi 43-05 impose une declaration de soupcon (art. 9) SANS seuil chiffre pour les banques et les
etablissements de paiement. Le champ 'seuil' dit donc honnetement si le chiffre vient d'un texte ou de nous.
"""
from pyspark.sql import functions as F
from config import SEUIL_CONTROLE, SEUIL_ESPECES_JOUR, SEUIL_ESPECES_OPERATION

LOI_43_05 = "Loi 43-05 modifiée par la loi 12-18 (BO n° 7018 du 2 septembre 2021)"

REGLES = {
    "R1_MONTANT_HORS_PROFIL": lambda: (F.col("montant_ratio_profil") > 5) & (F.col("montant") > 2000),
    "R2_FRACTIONNEMENT": lambda: (F.col("type_transaction") == "TRANSFERT")
                                 & (F.col("montant") >= SEUIL_CONTROLE * 0.9) & (F.col("montant") < SEUIL_CONTROLE),
    "R3_RAFALE": lambda: F.col("nb_tx_10min") > 5,
    "R4_PRISE_CONTROLE": lambda: (F.col("is_new_device") == 1) & (F.col("ratio_solde") >= 0.8)
                                 & (F.col("montant") > 500),
    "R5_NUIT_MONTANT": lambda: (F.col("is_nuit") == 1) & (F.col("montant") > 3000),
    "R6_CUMUL_ESPECES": lambda: F.col("cumul_especes_24h") > SEUIL_ESPECES_JOUR,
    "R7_ESPECES_20000": lambda: F.col("type_transaction").isin("RETRAIT", "DEPOT")
                                & (F.col("montant") >= SEUIL_ESPECES_OPERATION),
    "R8_TRANSIT_RAPIDE": lambda: F.col("transit_rapide") == 1,
}

# Fiche de chaque regle : texte de reference et origine du seuil, repris dans le rapport
CATALOGUE = {
    "R1_MONTANT_HORS_PROFIL": {
        "libelle": "Montant hors profil",
        "description": "Montant plus de 5 fois supérieur aux habitudes du compte et supérieur à 2 000 MAD",
        "reference": f"{LOI_43_05}, art. 4 : opérations en cohérence avec le profil de risque du client",
        "seuil": "Seuil opérationnel du projet (le texte ne fixe pas de chiffre)"},
    "R2_FRACTIONNEMENT": {
        "libelle": "Fractionnement sous 5 000 MAD",
        "description": "Transfert de 4 500 à 4 999 MAD, juste sous le seuil de 5 000 MAD",
        "reference": "Guide LBC-FT de Bank Al-Maghrib (mars 2025), phase de conversion : fractionnement puis "
                     "regroupement ; circulaire BAM 7/W/16 du 10 juin 2016",
        "seuil": "5 000 MAD = plafond du compte de paiement de niveau 2 ; marge de 10 % choisie par le projet"},
    "R3_RAFALE": {
        "libelle": "Rafale d'opérations",
        "description": "Plus de 5 opérations du même compte en 10 minutes",
        "reference": f"{LOI_43_05}, art. 3 : mesures de vigilance et de détection fondées sur les risques",
        "seuil": "Seuil opérationnel du projet"},
    "R4_PRISE_CONTROLE": {
        "libelle": "Prise de contrôle du compte",
        "description": "Appareil inconnu et au moins 80 % du solde vidé (plus de 500 MAD)",
        "reference": f"{LOI_43_05}, art. 4 : risques liés aux technologies nouvelles ; Code pénal, art. 574-2 : "
                     "atteinte aux systèmes de traitement automatisé des données",
        "seuil": "Seuil opérationnel du projet"},
    "R5_NUIT_MONTANT": {
        "libelle": "Gros montant de nuit",
        "description": "Plus de 3 000 MAD entre 0 h et 5 h",
        "reference": f"{LOI_43_05}, art. 3 et 4 : approche par les risques et cohérence avec les activités du client",
        "seuil": "Seuil opérationnel du projet"},
    "R6_CUMUL_ESPECES": {
        "libelle": "Cumul d'espèces sur 24 h",
        "description": "Plus de 5 000 MAD de dépôts et retraits en espèces sur 24 h glissantes",
        "reference": "Code général des impôts, art. 11-II : 5 000 MAD par jour et par fournisseur pour les charges "
                     "payées en espèces ; loi 43-05, art. 4 : origine et destination des fonds",
        "seuil": "5 000 MAD, repère fiscal utilisé comme indicateur de risque (pas une interdiction de retrait)"},
    "R7_ESPECES_20000": {
        "libelle": "Espèces à partir de 20 000 MAD",
        "description": "Dépôt ou retrait d'au moins 20 000 MAD en une seule opération",
        "reference": "Code général des impôts, art. 193 : amende de 6 % sur les transactions d'au moins 20 000 MAD "
                     "réglées en espèces",
        "seuil": "20 000 MAD, repère fiscal utilisé comme indicateur de risque"},
    "R8_TRANSIT_RAPIDE": {
        "libelle": "Transit rapide (compte de passage)",
        "description": "90 à 100 % d'un transfert reçu est renvoyé en moins d'une heure",
        "reference": f"{LOI_43_05}, art. 4 : s'assurer de l'origine et de la destination des fonds",
        "seuil": "Seuil opérationnel du projet"},
}
# Regles FORTES : plus de 90 % de precision, mesuree sur la periode d'APPRENTISSAGE seulement (avant le 10/10).
# Une regle forte suffit pour le niveau MOYEN ; les autres (R1, R5, R6) sont des signaux de vigilance.
REGLES_FORTES = ["R2_FRACTIONNEMENT", "R3_RAFALE", "R4_PRISE_CONTROLE", "R7_ESPECES_20000", "R8_TRANSIT_RAPIDE"]
for _nom, _fiche in CATALOGUE.items():
    _fiche["force"] = "forte" if _nom in REGLES_FORTES else "vigilance"
assert set(REGLES) == set(CATALOGUE), "chaque regle doit avoir sa fiche"


def appliquer_regles(df, regles=None):
    """Ajoute r_<regle> (0/1), regles (texte), nb_regles et regle_forte (0/1)."""
    regles = regles or list(REGLES)
    for nom in regles:
        df = df.withColumn("r_" + nom, F.when(REGLES[nom](), 1).otherwise(0))
    df = df.withColumn("regles", F.concat_ws("|", *[F.when(F.col("r_" + n) == 1, F.lit(n)) for n in regles]))
    df = df.withColumn("regle_forte", F.greatest(F.lit(0), F.lit(0), *[F.col("r_" + n) for n in regles if n in REGLES_FORTES]))
    return df.withColumn("nb_regles", sum(F.col("r_" + n) for n in regles))
