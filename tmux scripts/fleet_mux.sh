#!/usr/bin/env bash
set -euo pipefail

# ========= CONFIG =========
NETID="${NETID:-acloh2}"
SESSION="${SESSION:-fleet}"
PREFIX="fa25-cs425-88"
DOMAIN=".cs.illinois.edu"
SSH_OPTS="-o StrictHostKeyChecking=accept-new"
# ==========================

# If session already exists, just attach
if tmux has-session -t "${SESSION}" 2>/dev/null; then
  tmux attach -t "${SESSION}"
  exit 0
fi

# --- Window 1: all (VM01..VM10) ---
tmux new-session -d -s "${SESSION}" "ssh ${SSH_OPTS} ${NETID}@${PREFIX}01${DOMAIN}"
tmux rename-window -t "${SESSION}:0" "all"

for n in $(seq -w 02 10); do
  tmux split-window -t "${SESSION}:all" -v "ssh ${SSH_OPTS} ${NETID}@${PREFIX}${n}${DOMAIN}"
  tmux select-layout -t "${SESSION}:all" tiled
done

# Helpful: select pane 0 (VM01) and show how to zoom
tmux select-pane -t "${SESSION}:all".0

# --- Window 2: workers (VM02..VM10) with broadcast on ---
tmux new-window -t "${SESSION}" -n "workers" "ssh ${SSH_OPTS} ${NETID}@${PREFIX}02${DOMAIN}"
for n in $(seq -w 03 10); do
  tmux split-window -t "${SESSION}:workers" -v "ssh ${SSH_OPTS} ${NETID}@${PREFIX}${n}${DOMAIN}"
  tmux select-layout -t "${SESSION}:workers" tiled
done
tmux set-window-option -t "${SESSION}:workers" synchronize-panes on

# --- Tips banner (shows once you attach) ---
tmux display-message -t "${SESSION}" "Window 'all': 10 panes (VM01..VM10). Pane 0 is VM01. Press Ctrl-b z to zoom VM01."
tmux display-message -t "${SESSION}" "Window 'workers': panes are VM02..VM10 with synchronize-panes ON (broadcast). Toggle with: Ctrl-b : set-window-option synchronize-panes off"

# Attach
tmux select-window -t "${SESSION}:all"
tmux attach -t "${SESSION}"
