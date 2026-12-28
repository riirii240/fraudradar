"""
FraudRadar MA - simulateur du systeme de paiement (source du flux temps reel, comme serveur_socket.py du TP6)
Rejoue data/raw/transaction_flux.csv (une journee jamais vue par le batch) sous forme de lignes JSON
sur le port 9999. Le script 06 ouvre 2 connexions (detection + rafales) : on attend 2 clients.

Terminal 1 : python 05_socket_simulateur.py [--tps 40] [--clients 2] [--boucle]
Terminal 2 : python 06_streaming_detection.py
"""
import argparse
import csv
import json
import os
import socket
import threading
import time

import config

ap = argparse.ArgumentParser()
ap.add_argument("--port", type=int, default=9999)
ap.add_argument("--tps", type=float, default=40, help="transactions envoyees par seconde")
ap.add_argument("--clients", type=int, default=2, help="nombre de connexions Spark a attendre")
ap.add_argument("--boucle", action="store_true", help="rejouer le fichier en boucle")
args = ap.parse_args()

with open(os.path.join(config.RAW, "transaction_flux.csv"), encoding="utf-8") as f:
    lignes = list(csv.DictReader(f))
for l in lignes:  # typage pour un JSON propre
    for c in ("montant", "solde_avant", "solde_apres"):
        l[c] = float(l[c])
    l["id_ville"], l["is_fraud"] = int(l["id_ville"]), int(l["is_fraud"])
print(f"{len(lignes)} transactions a rejouer ({sum(l['is_fraud'] for l in lignes)} frauduleuses)")

serveur = socket.socket()
serveur.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
serveur.bind(("localhost", args.port))
serveur.listen(5)
clients, verrou = [], threading.Lock()


def accepter():
    while True:
        conn, addr = serveur.accept()
        with verrou:
            clients.append(conn)
        print(f"Spark connecte : {addr} ({len(clients)} connexion(s))")


threading.Thread(target=accepter, daemon=True).start()
print(f"En attente de {args.clients} connexion(s) Spark sur le port {args.port}...")
while len(clients) < args.clients:
    time.sleep(0.2)
time.sleep(2)  # laisse Spark demarrer ses requetes

try:
    while True:
        for i, l in enumerate(lignes, 1):
            msg = (json.dumps({**l, "envoye_ts": time.time()}) + "\n").encode("utf-8")   # heure d'envoi : mesure la latence
            with verrou:
                for c in list(clients):
                    try:
                        c.sendall(msg)
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        clients.remove(c)
            if i % 200 == 0:
                print(f"  {i}/{len(lignes)} transactions envoyees")
            time.sleep(1.0 / args.tps)
        print("Fin du fichier.")
        if not args.boucle:
            break
    print("Flux termine. Ctrl+C pour fermer le serveur.")
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    for c in clients:
        c.close()
    serveur.close()
