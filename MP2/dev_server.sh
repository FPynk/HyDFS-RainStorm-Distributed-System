#!/usr/bin/env bash
set -euo pipefail
mkdir -p bin
echo "[build] go build -o bin/gossiper ./gossiper"
go build -o bin/gossiper ./gossiper
echo "[run]   ./bin/gossiper"
exec ./bin/gossiper