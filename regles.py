"""
FraudRadar MA - F6 : moteur de regles metier, partage entre le batch (04) et le streaming (06).
Chaque regle est une colonne 0/1 ; 'regles' liste les regles declenchees ; 'nb_regles' les compte.
"""
from pyspark.sql import functions as F
from config import SEUIL_CONTROLE

REGLES = {
    "R1_MONTANT_HORS_PROFIL": lambda: (F.col("montant_ratio_profil") > 5) & (F.col("montant") > 2000),
    "R2_FRACTIONNEMENT": lambda: (F.col("type_transaction") == "TRANSFERT")
                                 & (F.col("montant") >= SEUIL_CONTROLE * 0.9) & (F.col("montant") < SEUIL_CONTROLE),
    "R3_RAFALE": lambda: F.col("nb_tx_10min") > 5,
    "R4_PRISE_CONTROLE": lambda: (F.col("is_new_device") == 1) & (F.col("ratio_solde") >= 0.8)
                                 & (F.col("montant") > 500),
    "R5_NUIT_MONTANT": lambda: (F.col("is_nuit") == 1) & (F.col("montant") > 3000),
}


def appliquer_regles(df, regles=None):
    """Ajoute r_<regle> (0/1), regles (texte) et nb_regles. 'regles' permet d'exclure R3 en streaming."""
    regles = regles or list(REGLES)
    for nom in regles:
        df = df.withColumn("r_" + nom, F.when(REGLES[nom](), 1).otherwise(0))
    df = df.withColumn("regles", F.concat_ws("|", *[F.when(F.col("r_" + n) == 1, F.lit(n)) for n in regles]))
    return df.withColumn("nb_regles", sum(F.col("r_" + n) for n in regles))
