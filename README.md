# FraudRadar MA — Détection de fraude Mobile Money avec Apache Spark

Projet du module **Processus décisionnel Big Data** (Pr. BENHADDI Meriem, 2026/2027).
Pipeline Spark complet : RDD, DataFrames, Spark SQL + MySQL, Structured Streaming, MLlib, analyse de graphe.

## Structure

| Fichier | Fonctionnalité | Technologies (TP) |
| --- | --- | --- |
| `data/generate_data.py` | F1 – données synthétiques (16 villes, 5 000 clients, 5 210 comptes, ~136 000 transactions sur 90 jours, 2,2 % de fraude, 5 scénarios) | Python pur |
| `sql/schema.sql` | Base MySQL `fraudradar` (ville, client, compte, transaction, alerte) | MySQL / XAMPP |
| `01_ingestion.py` | F2 – schéma explicite, contrôle qualité, chargement JDBC | DataFrames (TP4), JDBC (TP5) |
| `02_rdd_analyses.py` | F3 – statistiques de base | RDD, partitions, reduceByKey, aggregateByKey, union/intersection (TP2–TP3) |
| `03_dataframes_features.py` | F4 – profils de comptes, variables de détection | jointures, Window, pivot, explode, UDF (TP4) |
| `04_spark_sql_kpi.py` | F5 + F6 – KPI SQL, moteur de règles, alertes batch | Spark SQL, vues temporaires, écriture MySQL (TP5) |
| `regles.py` | 5 règles métier partagées batch / streaming | — |
| `05_socket_simulateur.py` | Rejoue une journée de transactions en JSON sur le port 9999 | socket (TP6) |
| `06_streaming_detection.py` | F7 – détection temps réel + rafales sur fenêtre glissante | Structured Streaming (TP6) |
| `07_mllib_modele.py` | F8 – Random Forest vs régression logistique | MLlib |
| `08_graphe.py` | F9 – PageRank, composantes connexes, motif de transit | graphes sur RDD (principe GraphX/Pregel) |
| `config.py` | Session Spark, connexion MySQL, lecture/écriture des tables | — |
| `run_batch.py` | Enchaîne toute la partie batch | — |

## Installation (Windows, comme TP1/TP5/TP6)

1. Java 17/21, Python, Spark 4.x, winutils, `pip install pyspark` (TP1).
2. XAMPP : démarrer MySQL, puis importer `sql/schema.sql` dans phpMyAdmin.
3. Driver `mysql-connector-j-xx.jar` dans le dossier `jars` de Spark (TP5).
4. Ouvrir `config.py` et adapter `MYSQL_JAR` (ou définir la variable d'environnement `MYSQL_JAR`) et le mot de passe MySQL si vous en avez un.
5. Pour le streaming sous Windows : `hadoop.dll` dans `C:\winutils\bin` (TP6). Le contournement natif est déjà dans `config.get_spark`.

## Exécution

```bash
python run_batch.py                 # tout le batch, ~5-10 min sur un portable
# ou étape par étape :
python data/generate_data.py
python 01_ingestion.py
python 02_rdd_analyses.py
python 03_dataframes_features.py
python 04_spark_sql_kpi.py
python 07_mllib_modele.py           # option --cv : validation croisée (plus long)
python 08_graphe.py
```

Temps réel (2 terminaux, après le batch pour avoir le modèle et les profils) :

```bash
# terminal 1
python 05_socket_simulateur.py --tps 40
# terminal 2
python 06_streaming_detection.py
```

Sans MySQL (test rapide) : `set FRAUDRADAR_NO_MYSQL=1` (Windows) ou `export FRAUDRADAR_NO_MYSQL=1`. Les tables sont alors des fichiers Parquet dans `data/warehouse/`.

## Résultats obtenus (seed 42)

| Mesure | Valeur |
| --- | --- |
| Règles métier seules (historique) | précision 63 %, rappel 59 % ; réseaux circulaires détectés à 8 % seulement |
| Régression logistique (test temporel, 20 derniers jours) | AUC-PR 0,76, rappel 99 %, précision 41 % |
| Random Forest (seuil 0,5) | AUC-PR 0,95, précision 78 %, rappel 97 % |
| Streaming (règles + modèle, 1 538 transactions rejouées) | précision 79 %, rappel 88 % |
| Graphe (PageRank + transit rapide) | 86 % des 90 comptes mules dans le top 90 |

Limite à dire dans le rapport : les fraudes sont simulées selon des scénarios connus, donc ces scores sont meilleurs que ce qu'on obtiendrait sur des données réelles. Le jeu public PaySim permet un test plus difficile.

## Tables MySQL produites

`kpi_type_rdd`, `profil_compte`, `kpi_ville`, `kpi_canal_heure`, `kpi_type`, `eval_regles`, `alerte` (BATCH_REGLES et STREAMING), `alerte_rafale`, `eval_modeles`, `score_ml`, `score_graphe`.

## Note sur GraphX

GraphX n'existe qu'en Scala/Java. En Python, le module graphe reproduit son modèle (RDD de sommets + RDD d'arêtes, itérations de messages type Pregel). Si l'enseignante demande une bibliothèque de graphe, GraphFrames (`--packages graphframes:...`) offre `pageRank()` et `connectedComponents()` sur DataFrames.
