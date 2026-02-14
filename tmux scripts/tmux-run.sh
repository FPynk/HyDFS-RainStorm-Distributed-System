#!/usr/bin/env bash
set -euo pipefail

# ===== EDIT ONLY IF NEEDED =====
REPO_URL="${REPO_URL:-git@gitlab.engr.illinois.edu:acloh2/gxx.git}"  # override with HTTPS+token when running
BRANCH="${BRANCH:-main}"
REPO_DIR="${REPO_DIR:-/opt/gxx/app}"
SESSION="${SESSION:-gxx}"
PORT="${PORT:-8080}"
TERM_PATTERN="${TERM_PATTERN:-test}"
OPTS="${OPTS:-}"
ROLE="${ROLE:-auto}"   # auto | server | client
# ===============================

# Try to locate go if not on PATH (common RHEL locations)
/usr/bin/go version >/dev/null 2>&1 || {
  for cand in /usr/bin/go /usr/local/go/bin/go /usr/lib/golang/bin/go; do
    if [ -x "$cand" ]; then export PATH="$(dirname "$cand"):$PATH"; break; fi
  done
}

mkdir -p "$REPO_DIR"
cd "$REPO_DIR"

# Clone once if missing
if [ ! -d .git ]; then
  git clone "$REPO_URL" .
fi

# Check remote for updates
git fetch --quiet origin "$BRANCH" || true
LOCAL=$(git rev-parse HEAD 2>/dev/null || echo none)
REMOTE=$(git rev-parse "origin/$BRANCH" 2>/dev/null || echo none)

changed=1
if [ "$LOCAL" = "$REMOTE" ] && tmux has-session -t "$SESSION" 2>/dev/null; then
  changed=0
fi

# Pull & build only if new
if [ "$LOCAL" != "$REMOTE" ]; then
  git reset --hard "origin/$BRANCH"
  mkdir -p bin
  go version >/dev/null 2>&1 || { echo "Go not found in PATH"; exit 1; }
  # Adjust paths if your commands aren’t under ./cmd/<name>
  go build -o bin/server    ./cmd/server
  go build -o bin/logclient ./cmd/logclient
fi

# Role: VM01 = client, others = server (by hostname)
H=$(hostname)
SUFFIX="02"
if [[ "$H" =~ fa25-cs425-([0-9A-Za-z]{2})([0-9]{2})\.cs\.illinois\.edu ]]; then
  SUFFIX="${BASH_REMATCH[2]}"
fi
if [ "$ROLE" = "auto" ]; then
  if [ "$SUFFIX" = "01" ]; then ROLE="client"; else ROLE="server"; fi
fi

# Default workers for client (02..10 on PORT)
if [ "$ROLE" = "client" ] && [ -z "${WORKERS:-}" ]; then
  w=()
  for n in 2 3 4 5 6 7 8 9 10; do
    w+=("fa25-cs425-88$(printf '%02d' "$n").cs.illinois.edu:${PORT}")
  done
  WORKERS=$(IFS=,; echo "${w[*]}")
fi

# Only bounce if changed OR not running
if [ "$changed" -eq 0 ]; then
  echo "Up to date; tmux session '$SESSION' already running."
  exit 0
fi

# Restart tmux
tmux kill-session -t "$SESSION" 2>/dev/null || true
tmux new-session -d -s "$SESSION" -c "$REPO_DIR"

if [ "$ROLE" = "client" ]; then
  tmux rename-window -t "$SESSION:0" client
  tmux send-keys  -t "$SESSION:client" "./bin/logclient -term \"$TERM_PATTERN\" -opts \"$OPTS\" -workers \"$WORKERS\"" C-m
  echo "Started CLIENT in tmux '$SESSION'. Attach: tmux attach -t $SESSION"
else
  tmux rename-window -t "$SESSION:0" server
  # If your server needs flags (e.g. port), add them here: ./bin/server -port ":$PORT"
  tmux send-keys  -t "$SESSION:server" "./bin/server" C-m
  echo "Started SERVER in tmux '$SESSION'. Attach: tmux attach -t $SESSION"
fi
