"""Enchaine toute la partie batch en executant les notebooks (les resultats restent dans chaque notebook).
Usage : python run_batch.py            (tout, ~5-10 min)
        python run_batch.py 07 09 11   (seulement certaines etapes)"""
import subprocess
import sys
import time

ETAPES = ["01_ingestion", "02_rdd_analyses", "03_dataframes_features", "04_spark_sql_kpi", "07_mllib_modele",
          "08_graphe", "09_ml_comparaison", "11_moteur_deux_couches", "12_reentrainement"]
choix = sys.argv[1:]
for nom in [e for e in ETAPES if not choix or e[:2] in choix]:
    t0 = time.time()
    print(f"########## {nom} ##########", flush=True)
    r = subprocess.run([sys.executable, "-m", "jupyter", "nbconvert", "--to", "notebook", "--execute", "--inplace",
                        "--ExecutePreprocessor.timeout=-1", nom + ".ipynb"], capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stderr[-4000:])
        sys.exit(f"Echec de {nom} : corriger puis relancer a partir de cette etape.")
    print(f"########## {nom} termine en {time.time() - t0:.0f} s ##########", flush=True)
print("\nBatch termine. Temps reel : python 05_socket_simulateur.py, puis executer 06_streaming_detection.ipynb")
