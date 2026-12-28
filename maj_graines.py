import json
# 1) notebook 07 : on remplace la fin de la cellule 6bis par la version 5 graines
nb = json.load(open("07_mllib_modele.ipynb", encoding="utf-8"))
NOUVELLE_FIN = r'''    # Le Random Forest change un peu a chaque entrainement (graine aleatoire).
    # Pour ne pas confondre ce hasard avec l'effet des decisions, on entraine 5 fois AVANT et 5 fois APRES
    # (memes graines) et on compare les MOYENNES sur le meme jeu de test.
    GRAINES = [1, 2, 3, 4, 5]
    resultats = {"avant": [], "apres": []}
    for graine in GRAINES:
        rf_g = RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="poids",
                                      numTrees=80, maxDepth=8, seed=graine)
        pipe_g = Pipeline(stages=indexers + [encoder, assembler, rf_g])
        for cle, donnees in (("avant", train), ("apres", train_fb)):
            r, _ = rapport(f"RF {cle} decisions, graine {graine}", pipe_g.fit(donnees).transform(test_fb))
            resultats[cle].append(r)

    def moyenne(liste, nom):
        ligne = {"modele": nom, "seuil": 0.5}
        for m in ("auc_pr", "auc_roc", "precision", "rappel", "f1", "tp", "fp", "fn", "tn"):
            valeurs = [r[m] for r in liste]
            ligne[m] = round(sum(valeurs) / len(valeurs), 4)
            ligne[m + "_ecart"] = round(max(valeurs) - min(valeurs), 4)   # plus grand ecart entre graines
        return ligne

    avant = moyenne(resultats["avant"], f"RF avant decisions (moyenne {len(GRAINES)} graines)")
    apres = moyenne(resultats["apres"], f"RF apres decisions (moyenne {len(GRAINES)} graines)")
    titre("BILAN AVANT / APRES (moyennes)")
    for m in ("auc_pr", "precision", "rappel", "fp"):
        diff = apres[m] - avant[m]
        bruit = max(avant[m + "_ecart"], apres[m + "_ecart"])
        verdict = "difference plus grande que le hasard" if abs(diff) > bruit else "dans le hasard (pas significatif)"
        print(f"  {m:10s} avant {avant[m]}  ->  apres {apres[m]}   (ecart entre graines : {bruit})  -> {verdict}")
    config.execute_sql(spark, "DROP TABLE IF EXISTS eval_feedback")   # les colonnes ont change depuis la 1re version
    config.write_table(spark.createDataFrame([avant, apres]), "eval_feedback")

    rf_fb = pipe_rf.fit(train_fb)   # modele final (graine 42) sauvegarde a part
    rf_fb.write().overwrite().save(config.MODEL_PATH + "_feedback")
    if REMPLACER_MODELE:
        rf_model = rf_fb   # sauvegarde par la cellule suivante
'''
n = 0
for c in nb["cells"]:
    src = "".join(c["source"])
    if c["cell_type"] == "code" and "6bis" in src and "GRAINES" not in src:
        debut = src.index('    rf_fb = pipe_rf.fit(train_fb)\n')
        c["source"] = (src[:debut] + NOUVELLE_FIN).splitlines(True)
        c["outputs"] = []
        c["execution_count"] = None
        n += 1
json.dump(nb, open("07_mllib_modele.ipynb", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("cellule 6bis remplacee :", n)

# 2) web/index.html : phrase de verdict sous la carte avant / apres
h = open("web/index.html", encoding="utf-8").read()
FIN = '\n    : `<p class="text-sm text-zinc-400">Pas encore'
AJOUT = r'''
      ${avant.auc_pr_ecart !== undefined ? (() => {
        const diff = apres.auc_pr - avant.auc_pr, bruit = Math.max(avant.auc_pr_ecart, apres.auc_pr_ecart);
        return `<p class="text-sm mt-3 ${Math.abs(diff) > bruit ? "text-rose-700" : "text-zinc-500"} first-letter:uppercase">
          ${esc((avant.modele.match(/\((.*)\)/) || [])[1] || "")} · écart d'AUC-PR ${diff >= 0 ? "+" : ""}${nb(diff, 3)}
          pour un écart de ${nb(bruit, 3)} entre graines :
          <b>${Math.abs(diff) > bruit ? "différence plus grande que le hasard" : "dans le hasard, effet non significatif"}</b></p>`;
      })() : ""}`'''
if "entre graines" not in h:
    ANCIEN = '.join("")}</div>`' + FIN
    assert h.count(ANCIEN) == 1, "index.html inattendu : remplacer le fichier a la main"
    h = h.replace(ANCIEN, '.join("")}</div>' + AJOUT + FIN)
    open("web/index.html", "w", encoding="utf-8").write(h)
print("index.html a jour :", "entre graines" in h)
