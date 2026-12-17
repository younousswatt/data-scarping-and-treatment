#!/usr/bin/env bash
# Lanceur Linux / macOS : installe tout au premier lancement, puis démarre le pipeline.
# Usage : ./lancer.sh            (questions interactives)
#         ./lancer.sh https://exemple.com -y --max-pages 300
set -e
cd "$(dirname "$0")"

PYTHON="${PYTHON:-python3}"
if ! command -v "$PYTHON" >/dev/null 2>&1; then
    echo "Python 3 est introuvable. Installez-le (3.10 ou plus récent) puis relancez."
    exit 1
fi

if [ ! -f .venv/installe.ok ]; then
    echo "Première utilisation : installation des dépendances (une seule fois)..."
    if ! "$PYTHON" -m venv .venv; then
        echo "Impossible de créer l'environnement. Sous Ubuntu/Debian : sudo apt install python3-venv"
        exit 1
    fi
    .venv/bin/python -m pip install --quiet --upgrade pip
    .venv/bin/python -m pip install --quiet -r collecteur/requirements.txt
    touch .venv/installe.ok
fi

exec .venv/bin/python pipeline.py "$@"
