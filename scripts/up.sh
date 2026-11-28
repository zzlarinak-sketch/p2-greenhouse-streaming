#!/bin/bash
set -e
cd "$(dirname "$0")/.."
bash scripts/download_jars.sh
docker compose up -d
docker compose ps
