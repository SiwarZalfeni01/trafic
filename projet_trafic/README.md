# Prédiction du trafic et détection de la congestion (PySpark)

Jeu de données : UCI *Metro Interstate Traffic Volume* (n° 492).

## Structure

    notebooks/
      01_exploration.ipynb   exploration, qualité, nettoyage
      02_modelisation.ipynb  prédiction du volume et niveaux de congestion (Spark ML)
      03_streaming.ipynb     simulation temps réel (Structured Streaming)
    src/common.py            nettoyage et variables partagés par les notebooks
    data/                    fichier CSV
    outputs/                 graphiques, modèle et résultats générés

**Ordre d'exécution : 01, puis 02, puis 03** (le 03 charge le modèle créé par le 02).
Le notebook 02 prend plusieurs minutes.

## Avec Docker (recommandé : ni Java ni Python à installer)

    docker compose up --build

Ouvrir ensuite http://localhost:8888 et lancer les notebooks. Prévoir au moins 4 Go de mémoire pour Docker.

Pour tout exécuter sans interface :

    docker compose run --rm trafic ./run_all.sh

## Sans Docker

Prérequis : Python 3.10+ et Java 17 ou 21.

    pip install -r requirements.txt
    jupyter lab

Sous Windows, Spark peut exiger winutils : préférer Docker ou WSL.
