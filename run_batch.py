"""Enchaine toute la partie batch : generation -> ingestion -> RDD -> DataFrames -> SQL -> MLlib -> graphe."""
import subprocess
import sys
import time

ETAPES = ["data/generate_data.py", "01_ingestion.py", "02_rdd_analyses.py", "03_dataframes_features.py",
          "04_spark_sql_kpi.py", "07_mllib_modele.py", "08_graphe.py"]

for script in ETAPES:
    t0 = time.time()
    print(f"\n########## {script} ##########", flush=True)
    if subprocess.run([sys.executable, script]).returncode != 0:
        sys.exit(f"Echec de {script} : corriger puis relancer a partir de cette etape.")
    print(f"########## {script} termine en {time.time() - t0:.0f} s ##########", flush=True)
print("\nBatch termine. Pour le temps reel : 05_socket_simulateur.py puis 06_streaming_detection.py")
