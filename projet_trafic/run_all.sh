#!/bin/sh
# Exécute les trois notebooks dans l'ordre (sans interface) et enregistre les résultats dans les notebooks.
set -e
cd "$(dirname "$0")/notebooks"
for nb in 01_exploration 02_modelisation 03_streaming; do
  echo ">>> $nb"
  jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=-1 "$nb.ipynb"
done
