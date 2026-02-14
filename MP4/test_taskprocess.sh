#!/usr/bin/env bash
# Feed the first 256 lines of dataset1 through taskprocess and filter for 'A'.
# Usage: ./test_taskprocess.sh [path/to/taskprocess] [path/to/dataset]

set -euo pipefail

BIN="${1:-./taskprocess}"
DATASET="${2:-datasets/dataset1.csv}"
LINES=3001
TMP_OUT=""
TMP_IN=""

if [[ ! -x "$BIN" ]]; then
  echo "[error] taskprocess binary not found or not executable at: $BIN"
  echo "Build it with: go build -tags taskprocess -o taskprocess TaskProcess.go"
  exit 1
fi

if [[ ! -f "$DATASET" ]]; then
  echo "[error] dataset not found at: $DATASET"
  exit 1
fi

echo "[info] using taskprocess binary: $BIN"
echo "[info] using dataset: $DATASET (first $LINES lines)"

TMP_IN="$(mktemp)"
TMP_OUT="$(mktemp)"
trap 'rm -f "$TMP_IN" "$TMP_OUT"' EXIT

# Capture the first N lines so we can show input/output previews.
head -n "$LINES" "$DATASET" > "$TMP_IN"

echo "[info] preview (first 4 bytes per line) -- input"
cut -b 1-4 "$TMP_IN" | sed 's/^/[in ] /'

# Show filtered output while capturing it for counting and preview.
cat "$TMP_IN" | "$BIN" filter -pattern M | tee "$TMP_OUT"

echo "[info] preview (first 4 bytes per line) -- output"
cut -b 1-4 "$TMP_OUT" | sed 's/^/[out] /'

count=$(wc -l < "$TMP_OUT")
echo "[info] total output lines: $count"
