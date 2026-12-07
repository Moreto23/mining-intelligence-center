#!/usr/bin/env bash
set -euo pipefail

APP_DIR="/home/administrator/mining-intelligence-center"
cd "$APP_DIR"

echo "Actualizando código desde origin/main..."
git fetch origin main
git reset --hard origin/main

echo "Instalando dependencias..."
.venv/bin/python -m pip install -r requirements.txt

echo "Reiniciando Streamlit..."
sudo /usr/bin/systemctl restart mining-intelligence
sudo /usr/bin/systemctl is-active --quiet mining-intelligence

echo "Despliegue completado."
