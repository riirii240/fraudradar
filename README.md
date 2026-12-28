# FraudRadar MA — Détection de fraude bancaire et mobile money avec Apache Spark

Projet du module **Processus décisionnel Big Data** (Pr. BENHADDI Meriem, 2026/2027).
Pipeline Spark complet : RDD, DataFrames, Spark SQL + MySQL, Structured Streaming, MLlib, analyse de graphe.

## Moteur de détection à deux couches

```
transaction -> variables (24 h passées) -> couche 1 : Random Forest (probabilité de fraude)      \
                                        -> couche 2 : 8 règles métier marocaines (regles.py)      -> alerte + niveau
```

Le même code (`moteur.py`) tourne en **batch** (notebook 11) et en **streaming** (notebook 06).

| Niveau | Condition |
| --- | --- |
| Élevé | les deux couches sont d'accord, ou probabilité >= 0,8 |
| Moyen | le modèle seul, une règle forte (R2, R3, R4, R7, R8), ou au moins 2 règles |
| Faible | une seule règle de vigilance (R1, R5, R6) |

Les textes de référence de chaque règle (loi 43-05 modifiée par la loi 12-18, Bank Al-Maghrib, Code général des impôts)
et l'origine de chaque seuil sont dans `CATALOGUE` (`regles.py`) et dans le rapport.

## Structure

| Fichier | Fonctionnalité | Technologies (TP) |
| --- | --- | --- |
| `data/generate_data.py` | F1 – données synthétiques (16 villes, 5 000 clients, 5 210 comptes, ~136 000 transactions, 5 scénarios de fraude) | Python |
| `sql/schema.sql` | Base MySQL `fraudradar` | MySQL / XAMPP |
| `01_ingestion.ipynb` | F2 – schéma explicite, contrôle qualité, chargement | DataFrames, JDBC |
| `02_rdd_analyses.ipynb` | F3 – statistiques de base | RDD |
| `03_dataframes_features.ipynb` | F4 – profils et variables de détection | jointures, Window, pivot, UDF |
| `04_spark_sql_kpi.ipynb` | F5 + F6 – KPI et évaluation des règles | Spark SQL |
| `regles.py` | **Couche 2** : 8 règles marocaines et leurs textes | DataFrames |
| `moteur.py` | **Moteur à deux couches**, commun au batch et au streaming | DataFrames, Window |
| `05_socket_simulateur.py` | Rejoue une journée de transactions sur le port 9999 | socket |
| `06_streaming_detection.ipynb` | F7 – détection en temps réel avec les deux couches | Structured Streaming |
| `07_mllib_modele.ipynb` | F8 – **couche 1** : Random Forest | MLlib |
| `08_graphe.ipynb` | F9 – réseaux de comptes | jointures Spark + NetworkX |
| `09_ml_comparaison.ipynb` | Comparaison des modèles, seuils, importances | MLlib |
| `10_paysim.ipynb` | Test sur le jeu public PaySim | MLlib |
| `11_moteur_deux_couches.ipynb` | Moteur en batch : évaluation et alertes | MLlib, DataFrames |
| `12_reentrainement.ipynb` | F12 – réentraînement avec les décisions de l'analyste | MLlib |
| `api.py`, `web/index.html` | F11 + F12 – interface analyste | FastAPI, Tailwind, Chart.js |

## Installation

1. Java 17 ou 21, Python 3.10+, puis `pip install -r requirements.txt`.
2. Démarrer MySQL (XAMPP) et importer `sql/schema.sql`. **Attention : ce script recrée la base `fraudradar` à vide.**
3. Le driver MySQL est déjà dans `jars/`. Utilisateur `root` sans mot de passe par défaut ; sinon définir `JDBC_USER` et `JDBC_PASSWORD`.
4. Windows : `setup_windows.ps1` et le dossier `hadoop/` sont fournis.

## Exécution

```bash
python run_batch.py                     # tout le batch
python 05_socket_simulateur.py          # terminal 1 : simulateur, attend Spark
jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=-1 06_streaming_detection.ipynb   # terminal 2
uvicorn api:app --port 8010             # terminal 3 : interface sur http://127.0.0.1:8010
```

Le notebook 06 peut aussi être exécuté dans Jupyter ou VS Code. Il efface la démo précédente à chaque lancement.
PaySim (notebook 10) : télécharger le CSV `ealaxi/paysim1` sur Kaggle et le mettre dans `data/paysim/`, ou définir `PAYSIM_CSV`.
Sans MySQL (test rapide, sans interface) : `FRAUDRADAR_NO_MYSQL=1`.

## Résultats

Données simulées ; test sur les 20 derniers jours (29 600 transactions, 614 fraudes).

| Détecteur | Précision | Rappel |
|---|---|---|
| Couche 1 : Random Forest | 80,5 % | 96,6 % |
| Couche 2 : règles marocaines | 58,3 % | 76,9 % |
| Moteur, niveaux élevé et moyen | 78,8 % | 98,0 % |
| Moteur, niveau élevé | 99,0 % | 80,6 % |

Streaming (1538 transactions, 114 fraudes) : rappel 91,2 % pour le moteur contre 72,8 % pour le modèle seul, précision 74,8 %, latence médiane 4,5 s.

Rapport : `rapport/Rapport_FraudRadar_MA_Ayoub_Ouyhia.pdf`.

## Note sur GraphX

GraphX n'existe qu'en Scala/Java. Ici, Spark filtre les transferts et cherche le motif de transit (jointure) ;
PageRank et les composantes connexes sont ensuite calculés avec NetworkX, car le graphe tient en mémoire.
