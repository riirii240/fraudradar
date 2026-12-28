"""
FraudRadar MA - moteur de detection a DEUX COUCHES, commun au batch (11) et au streaming (06).

    transaction -> variables d'historique -> couche 1 : Random Forest (probabilite de fraude)
                                          -> couche 2 : regles metier marocaines (regles.py)
                                          -> decision : alerte si une des deux couches se declenche
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config import SEUIL_ML
from regles import appliquer_regles

HISTORIQUE_S = 86400   # les variables regardent au plus 24 h en arriere


def ajouter_historique(tx):
    """Ajoute nb_tx_10min, cumul_especes_24h et transit_rapide. Chaque fenetre ne regarde que le passe.
    En streaming, on passe le micro-lot + les dernieres 24 h : le calcul est donc le meme qu'en batch."""
    ts = F.col("horodatage").cast("long")
    w_10min = Window.partitionBy("id_compte_source").orderBy(ts).rangeBetween(-600, 0)
    especes = F.when(F.col("type_transaction") == "RETRAIT", F.col("id_compte_source")) \
               .when(F.col("type_transaction") == "DEPOT", F.col("id_compte_dest"))
    w_especes = Window.partitionBy("compte_especes").orderBy(ts).rangeBetween(-HISTORIQUE_S, 0)

    # transit : chaque transfert est vu par l'emetteur (OUT) et par le beneficiaire (IN)
    p2p = tx.filter("type_transaction = 'TRANSFERT'")
    sortants = p2p.select("id_transaction", F.col("id_compte_source").alias("compte"), "horodatage", "montant",
                          F.lit("OUT").alias("sens"))
    entrants = p2p.select("id_transaction", F.col("id_compte_dest").alias("compte"), "horodatage", "montant",
                          F.lit("IN").alias("sens"))
    w_1h = Window.partitionBy("compte").orderBy(ts).rangeBetween(-3600, -1)
    transit = (sortants.unionByName(entrants)
               .withColumn("recus_1h", F.collect_list(F.when(F.col("sens") == "IN", F.col("montant"))).over(w_1h))
               .filter("sens = 'OUT'")
               .filter(F.exists("recus_1h", lambda m: (F.col("montant") / m).between(0.9, 1.0)))
               .select("id_transaction", F.lit(1).alias("transit_rapide")))

    return (tx.withColumn("nb_tx_10min", F.count("*").over(w_10min))
              .withColumn("compte_especes", especes)
              .withColumn("cumul_especes_24h", F.when(F.col("compte_especes").isNotNull(),
                                                      F.round(F.sum("montant").over(w_especes), 2)).otherwise(0.0))
              .drop("compte_especes")
              .join(transit, "id_transaction", "left").fillna({"transit_rapide": 0}))


def couche_ml(df, modele):
    """Couche 1 : probabilite du Random Forest (0 si le modele n'a pas encore ete entraine)."""
    if modele is None:
        return df.withColumn("proba_ml", F.lit(0.0))
    from pyspark.ml.functions import vector_to_array
    return (modele.transform(df).withColumn("proba_ml", F.round(vector_to_array("probability")[1], 4))
                  .drop("features", "rawPrediction", "probability", "prediction"))


def decider(df, seuil=SEUIL_ML):
    """Fusion des deux couches.
    ELEVE  : les deux couches sont d'accord, ou probabilite >= 0,8
    MOYEN  : le modele seul, une regle forte, ou au moins 2 regles
    FAIBLE : une seule regle de vigilance
    Le score suit l'echelle de l'interface : ELEVE des 0,75, MOYEN des 0,5, FAIBLE en dessous."""
    ml, nb, forte = F.col("proba_ml") >= seuil, F.col("nb_regles"), F.col("regle_forte") == 1
    return (df.withColumn("alerte", (ml | (nb > 0)).cast("int"))
              .withColumn("niveau", F.when((ml & (nb > 0)) | (F.col("proba_ml") >= 0.8), "ELEVE")
                                     .when(ml | forte | (nb >= 2), "MOYEN")
                                     .when(nb == 1, "FAIBLE"))
              .withColumn("score", F.when(F.col("niveau") == "ELEVE", F.greatest(F.col("proba_ml"), F.lit(0.75)))
                                    .when(F.col("niveau") == "MOYEN", F.least(F.greatest(F.col("proba_ml"), F.lit(0.6)), F.lit(0.74)))
                                    .when(F.col("niveau") == "FAIBLE", F.least(F.greatest(F.col("proba_ml"), F.lit(0.25)), F.lit(0.49))))
              .withColumn("regle", F.concat_ws("|", F.when(nb > 0, F.col("regles")), F.when(ml, F.lit("ML")))))


def scorer(df, modele, seuil=SEUIL_ML):
    """Les deux couches puis la decision, sur des transactions qui ont deja leurs variables."""
    return decider(appliquer_regles(couche_ml(df, modele)), seuil)


def colonnes_alerte(df, source, date_alerte):
    """Mise en forme pour la table MySQL 'alerte', au format lu par api.py.
    L'API divise par 4 le score des alertes BATCH_REGLES : il est donc enregistre sur 4 pour cette source."""
    score = F.col("score") * (4 if source == "BATCH_REGLES" else 1)
    return df.filter("alerte = 1").select("id_transaction", date_alerte.alias("date_alerte"), "regle", score.alias("score"),
                                          "proba_ml", "nb_regles", "niveau", F.lit(source).alias("source"))
