# FraudRadar MA — Détection de fraude Mobile Money avec Apache Spark

Projet du module **Processus décisionnel Big Data** (Pr. BENHADDI Meriem, 2026/2027).
Groupe : Rihab Zitouni · Taha Hakim · Ayoub Ouyhia.

Plateforme complète de détection de fraude : pipeline Spark (RDD, DataFrames, Spark SQL + MySQL,
Structured Streaming, MLlib, analyse de graphe) et interface web où un analyste voit les alertes
en direct, comprend pourquoi chacune existe, la confirme ou la rejette, et peut réentraîner le modèle
avec ses décisions.

**Principe : Spark écrit dans MySQL, l'interface lit seulement.** L'API ne lance aucun calcul Spark.

```
data/generate_data.py ──► 01 → 02 → 03 → 04 → 07 → 08 → 09 → 11 ──► MySQL ◄── api.py (FastAPI) ◄── web/index.html
05_socket_simulateur.py ──► 06_streaming_detection (temps réel) ──┘          │
                                                                              └── decisions de l'analyste ──► 07 (réentraînement)
```

## Moteur de détection à deux couches

Chaque transaction passe par un **Random Forest** (couche 1) et par **8 règles métier marocaines** (couche 2).
Le même code (`moteur.py`) sert en batch (notebook 11) et en streaming (notebook 06).

| Niveau | Condition |
| --- | --- |
| Élevé | les deux couches sont d'accord, ou probabilité >= 0,8 |
| Moyen | le modèle seul, une règle forte (R2, R3, R4, R7, R8), ou au moins 2 règles |
| Faible | une seule règle de vigilance (R1, R5, R6) |

Le texte de référence de chaque règle (loi 43-05 modifiée par la loi 12-18, Bank Al-Maghrib, Code général
des impôts, Code pénal) et l'origine de son seuil sont dans `CATALOGUE` (`regles.py`) et dans le rapport.

## Structure

| Fichier | Fonctionnalité | Technologies |
| --- | --- | --- |
| `data/generate_data.py` | F1 – données synthétiques : 16 villes, 5 000 clients, 5 210 comptes, ~136 000 transactions sur 90 jours, 2,2 % de fraude, 5 scénarios | Python |
| `sql/schema.sql` | Base MySQL `fraudradar` : ville, client, compte, transaction, alerte, decision_alerte | MySQL / XAMPP |
| `sql/decisions.sql` | F12 – ajoute la table `decision_alerte` à une base qui existait avant F12 | MySQL |
| `01_ingestion.ipynb` | F2 – schéma explicite, contrôle qualité, chargement JDBC | DataFrames (TP4), JDBC (TP5) |
| `02_rdd_analyses.ipynb` | F3 – statistiques de base | RDD, reduceByKey, aggregateByKey (TP2–TP3) |
| `03_dataframes_features.ipynb` | F4 – profils de comptes, variables de détection | jointures, Window, pivot, UDF (TP4) |
| `04_spark_sql_kpi.ipynb` | F5 + F6 – KPI SQL, évaluation des règles | Spark SQL, vues temporaires (TP5) |
| `regles.py` | Couche 2 : 8 règles marocaines, leurs textes et l'origine de leurs seuils | DataFrames |
| `moteur.py` | Moteur à deux couches, commun au batch et au streaming | DataFrames, Window |
| `05_socket_simulateur.py` | Rejoue une journée de transactions en JSON sur le port 9999 | socket (TP6) |
| `06_streaming_detection.ipynb` | F7 – détection temps réel + rafales sur fenêtre glissante | Structured Streaming (TP6) |
| `07_mllib_modele.ipynb` | F8 – régression logistique, Random Forest ; F12 – réentraînement avec les décisions de l'analyste | MLlib |
| `08_graphe.ipynb` | F9 – PageRank, composantes connexes, motif de transit rapide | graphes sur RDD (principe GraphX / Pregel) |
| `09_ml_comparaison.ipynb` | Comparaison des modèles (dont GBT), choix du seuil, importance des variables | MLlib |
| `10_paysim.ipynb` | Test sur le jeu public PaySim (Kaggle) : simulateur vs données plus réalistes | MLlib |
| `11_moteur_deux_couches.ipynb` | Moteur en batch : évaluation et alertes | MLlib, DataFrames |
| `12_reentrainement.ipynb` | Test complémentaire de F12 : décisions simulées s'il y en a moins de 30 | MLlib |
| `run_batch.py` | Exécute les notebooks du batch dans l'ordre | nbconvert |
| `tests/verifier_parite.py` | Vérifie que batch et streaming déclenchent les mêmes règles | Spark |
| `api.py` | F11 + F12 – API de l'interface : lecture MySQL, enregistrement des décisions, export CSV | FastAPI, PyMySQL |
| `web/index.html` | F11 – interface analyste (4 écrans) | Tailwind CSS, Chart.js, vis-network |
| `decider.py` | Démo F12 – prend 20 décisions via l'API, avec la méthode de l'analyste | Python |
| `reentrainer.py` | Démo F12 – exécute les cellules de réentraînement du notebook 07 | Python |
| `config.py` | Session Spark, connexion MySQL, lecture / écriture des tables | — |
| `rapport/` | Tableaux et figures produits par les notebooks 09 et 10, captures du streaming | — |

## Installation

### 1. Prérequis

- **Java 17 ou 21** (Spark 4 refuse Java 8). Vérifier avec `java -version`.
- **Python 3.10+** (Anaconda conseillé).
- **XAMPP** (MySQL + phpMyAdmin).

### 2. Bibliothèques Python

```bash
pip install -r requirements.txt
pip install "pandas>=2.2,<3"        # PySpark 4 exige pandas 2.2 ou plus
```

Si le téléchargement de PySpark (~450 Mo) coupe : télécharger `pyspark-4.x.tar.gz` sur pypi.org avec
le navigateur, puis `pip install ~/Downloads/pyspark-4.x.tar.gz`.

### 3. Particularités du système

**Windows** : le driver MySQL (`jars/`) et winutils (`hadoop/bin/`) sont dans le dépôt, `config.py` les
trouve tout seul. Vérification : `powershell -ExecutionPolicy Bypass -File .\setup_windows.ps1`.

**macOS** : pas de winutils. Indiquer Java à Spark :

```bash
echo 'export JAVA_HOME=$(/usr/libexec/java_home -v 17)' >> ~/.bash_profile    # ou -v 21
source ~/.bash_profile
```

Si un autre MySQL (Homebrew) occupe déjà le port 3306, celui de XAMPP ne démarre pas :
`brew services stop mysql`, puis démarrer MySQL dans XAMPP.

### 4. Base MySQL

1. Démarrer **MySQL** (et Apache pour phpMyAdmin) dans XAMPP.
2. phpMyAdmin → **Importer** → `sql/schema.sql` (crée la base `fraudradar`).
3. Si MySQL a un mot de passe : `export JDBC_PASSWORD=...` (macOS) ou `set JDBC_PASSWORD=...` (Windows)
   avant de lancer Jupyter et l'API.

Test rapide de Spark :

```bash
python -c "import config; s = config.get_spark('test'); print(s.range(5).count()); s.stop()"   # affiche 5
```

## Exécution du pipeline (batch)

```bash
python data/generate_data.py
```

Puis exécuter les notebooks **dans cet ordre** (noyau Python où PySpark est installé) :

`01_ingestion` → `02_rdd_analyses` → `03_dataframes_features` → `04_spark_sql_kpi` → `07_mllib_modele`
→ `08_graphe` → `09_ml_comparaison` → `11_moteur_deux_couches` → `12_reentrainement`

Ou tout en une commande : `python run_batch.py` (`python run_batch.py 07 11` pour certaines étapes).

Environ 5 à 10 minutes au total. `10_paysim` demande en plus le fichier PaySim de Kaggle dans
`data/paysim/` (ou la variable `PAYSIM_CSV`).

**Attention :** relancer `01_ingestion` vide toute la base, décisions de l'analyste comprises.

## Interface web et traitement des alertes (F11, F12)

### Lancer

```bash
pip install fastapi uvicorn pymysql     # une seule fois
uvicorn api:app --reload
```

Ouvrir **http://127.0.0.1:8000**. Connexion internet nécessaire : Tailwind, Chart.js et vis-network
sont chargés en ligne. Documentation automatique de l'API : http://127.0.0.1:8000/docs

### Les 4 écrans

| Écran | Contenu |
| --- | --- |
| Tableau de bord | 4 cartes KPI, activité quotidienne, taux de fraude par heure (pic de nuit), par ville, par scénario, par type ; filtres période / ville / canal qui recalculent tout l'écran ; carte « précision réelle des alertes » |
| Alertes en direct | tableau rafraîchi toutes les 3 s (heure, compte, type, montant, ville, canal, règle, score, niveau, statut) ; filtres ; fiche détaillée (règles expliquées en français, score, probabilité Random Forest, 10 dernières transactions du compte) ; boutons Confirmer / Rejeter / À vérifier ; export CSV |
| Performance | comparaison règles / régression logistique / Random Forest / GBT / streaming (précision, rappel, F1, AUC-PR) ; matrice de confusion avec curseur de seuil et nombre d'alertes par jour ; courbe précision-rappel ; importance des variables ; avant / après réentraînement |
| Réseau de comptes | graphe interactif (zoom, survol, clic) ; taille des nœuds = PageRank ; comptes centraux en rouge ; fiche du compte (montants reçus / envoyés, alertes, détection des profils de compte mule) |

### Endpoints de l'API

| Méthode | Route | Rôle |
| --- | --- | --- |
| GET | `/kpi`, `/kpi/jour`, `/kpi/heure`, `/kpi/ville`, `/kpi/scenario`, `/kpi/type` | indicateurs, tous filtrables par `debut`, `fin`, `ville`, `canal` |
| GET | `/filtres` | valeurs des listes déroulantes |
| GET | `/alertes` | alertes filtrées (`source`, `niveau`, `statut`, `tri`, `limit`) |
| GET | `/alertes/{id}` | fiche détaillée d'une alerte |
| POST | `/alertes/{id}/decision` | enregistre une décision : `{"decision": "CONFIRMEE" \| "REJETEE" \| "A_VERIFIER", "commentaire": "..."}` |
| GET | `/decisions/stats` | précision réelle = confirmées / (confirmées + rejetées), dernière décision de chaque alerte |
| GET | `/performance`, `/performance/matrice?seuil=0.5` | comparaison des détecteurs, matrice de confusion du Random Forest |
| GET | `/reseau`, `/reseau/compte/{id}` | graphe des transferts, fiche d'un compte |
| GET | `/export/alertes.csv` | export des alertes filtrées (lisible dans Excel) |

### Traitement des alertes (F12)

- Chaque décision est une nouvelle ligne horodatée de `decision_alerte` : on ne modifie jamais
  l'ancienne (traçabilité). Seule la **dernière** décision de chaque alerte compte dans les statistiques.
- « À vérifier » n'est pas encore une décision : elle n'entre ni dans la précision réelle ni dans
  le réentraînement.
- Le notebook `11` conserve les alertes batch déjà traitées par un analyste quand on le relance.

**Réentraînement** (cellule « 6bis » du notebook 07, ou `python reentrainer.py`) : les alertes
confirmées deviennent des exemples de fraude, les rejetées des exemples normaux ; ces transactions
sortent du jeu de test pour éviter toute fuite. Le résultat avant / après est écrit dans
`eval_feedback` et affiché sur l'écran Performance. Le nouveau modèle est sauvegardé à part
(`models/rf_fraude_feedback`) ; le streaming ne l'utilise que si `REMPLACER_MODELE = True`.

## Démo temps réel

1. Terminal 1 : `uvicorn api:app --reload`
2. Terminal 2 : `python 05_socket_simulateur.py --tps 8` (environ 3 minutes de flux)
3. Exécuter `06_streaming_detection.ipynb`
4. Écran « Alertes en direct », filtre Source = Temps réel : les alertes arrivent en environ 3 s
5. Fin du flux : le notebook s'arrête seul et affiche le bilan ; Ctrl + C dans le terminal 2 si besoin
6. `python decider.py` (20 décisions), puis `python reentrainer.py` (réentraînement)

Le notebook 06 efface lui-même le flux précédent (alertes, décisions et transactions en temps réel) à chaque
lancement, et s'arrête seul après 60 s sans transaction.

Sans MySQL (test rapide du pipeline) : `export FRAUDRADAR_NO_MYSQL=1` (ou `set` sous Windows) ; les
tables sont alors des fichiers Parquet dans `data/warehouse/`. L'interface, elle, a besoin de MySQL.

## Résultats obtenus (graine 42)

| Mesure | Valeur |
| --- | --- |
| Couche 2 : règles seules (test, 20 derniers jours) | précision 58 %, rappel 77 % |
| Régression logistique (test temporel, 20 derniers jours) | AUC-PR 0,76, rappel 99 %, précision 41 % |
| Couche 1 : Random Forest (seuil 0,5) | AUC-PR 0,95, précision 80 %, rappel 97 % |
| Moteur, niveaux élevé et moyen (test) | précision 79 %, rappel 98 % |
| Moteur, niveau élevé (test) | précision 99 %, rappel 81 % |
| Streaming, moteur (1 538 transactions rejouées) | précision 75 %, rappel 91 % ; modèle seul : 96 % et 73 % (machine d'Ayoub) |
| Délai d'affichage d'une alerte temps réel | ~1,5 s entre l'écriture par Spark et l'API, ~3 s à l'écran (rafraîchissement toutes les 3 s) |
| Graphe (PageRank + transit rapide) | 87 % des 90 comptes mules dans le top 90 |
| Réentraînement avec 21 décisions de l'analyste | AUC-PR 0,954 → 0,943 : écart dans la variabilité propre du Random Forest (±0,01 en changeant seulement la graine) ; effet non mesurable avec si peu de retours |

**Limites à dire dans le rapport :**

- Les fraudes sont simulées selon des scénarios connus : les scores sont meilleurs que sur des
  données réelles. PaySim (`10_paysim`) est encore plus facile : une seule règle, « tout le solde est vidé »,
  y trouve 97 % des fraudes. Ce n'est donc pas une preuve de robustesse.
- Spark ne construit pas exactement le même Random Forest d'une machine à l'autre : les chiffres
  varient légèrement selon l'ordinateur.
- Le réentraînement n'apprend presque rien des alertes évidentes (déjà notées à 99 % ou très bas
  par le modèle). Les retours utiles sont ceux des alertes incertaines, autour de 50 %
  (apprentissage actif).
- Pour une alerte temps réel, la probabilité du Random Forest n'est pas stockée séparément : elle est
  incluse dans le score affiché.

## Tables MySQL produites

`ville`, `client`, `compte`, `transaction`, `kpi_type_rdd`, `profil_compte`, `kpi_ville`,
`kpi_canal_heure`, `kpi_type`, `eval_regles`, `alerte` (BATCH_REGLES et STREAMING), `alerte_rafale`,
`eval_modeles`, `eval_comparaison`, `eval_moteur`, `eval_reentrainement`, `score_ml`, `score_graphe`, `decision_alerte` (décisions de
l'analyste), `eval_feedback` (avant / après réentraînement).

## Note sur GraphX

GraphX n'existe qu'en Scala / Java. En Python, le module graphe reproduit son modèle (RDD de sommets +
RDD d'arêtes, itérations de messages type Pregel). Si l'enseignante demande une bibliothèque de graphe,
GraphFrames (`--packages graphframes:...`) offre `pageRank()` et `connectedComponents()` sur DataFrames.
