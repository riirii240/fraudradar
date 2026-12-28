"""Verifie que le STREAMING donne exactement les memes alertes que le BATCH sur la journee rejouee.
Prerequis : 06 execute (MySQL). Lancer depuis la racine du projet : python tests/verifier_parite.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pyspark.sql import functions as F

import config
from moteur import ajouter_historique
from regles import REGLES

spark = config.get_spark("FraudRadar-Parite")
tx = config.read_table(spark, "transaction").filter("horodatage >= '2026-10-29'").cache()
hist = ajouter_historique(tx).filter("id_transaction LIKE 'S%'")
# les 5 regles qui ne dependent que de la transaction et de l'historique
regles = ["R2_FRACTIONNEMENT", "R3_RAFALE", "R6_CUMUL_ESPECES", "R7_ESPECES_20000", "R8_TRANSIT_RAPIDE"]
flux = config.read_table(spark, "alerte").filter("source = 'STREAMING'").select("id_transaction", "regle")
comp = hist.join(flux, "id_transaction", "left").fillna({"regle": ""}).cache()
total, ecarts = comp.count(), 0
for r in regles:
    batch, stream = F.coalesce(REGLES[r](), F.lit(False)), F.col("regle").contains(r)
    n = comp.filter(batch != stream).count()
    ecarts += n
    print(f"{r:22s} batch {comp.filter(batch).count():4d} | streaming {comp.filter(stream).count():4d} | ecarts {n}")
print(f"{total} transactions comparees : {'OK, aucune difference' if ecarts == 0 else str(ecarts) + ' ECARTS'}")
spark.stop()
sys.exit(1 if ecarts else 0)
