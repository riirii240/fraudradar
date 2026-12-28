"""Execute seulement les cellules utiles du notebook 07 : 1, fonctions, Random Forest, 6bis."""
import json

cellules = ["".join(c["source"]) for c in json.load(open("07_mllib_modele.ipynb", encoding="utf-8"))["cells"]
            if c["cell_type"] == "code"]
utiles = [c for c in cellules if c.lstrip().startswith(("from pyspark.ml import Pipeline", "indexers ="))
          or 'titre("3. RANDOM FOREST")' in c or "6bis" in c]
print(f"{len(utiles)} cellules executees (attendu : 4)")
exec("\n\n".join(utiles) + "\nspark.stop()")