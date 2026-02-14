#!/usr/bin/env bash
set -euo pipefail

# ========= CONFIG =========
NETID="${NETID:-acloh2}"
SESSION="${SESSION:-fleet}"
PREFIX="fa25-cs425-88"
DOMAIN=".cs.illinois.edu"
SSH_OPTS="-o StrictHostKeyChecking=accept-new"
KILL_EXISTING="${KILL_EXISTING:-1}"   # 1 = always rebuild the session; 0 = attach if exists
# ==========================

# Optionally nuke the old session so layout is always fresh
if tmux has-session -t "${SESSION}" 2>/dev/null; then
  if [[ "$KILL_EXISTING" = "1" ]]; then
    tmux kill-session -t "${SESSION}" || true
  else
    tmux attach -t "${SESSION}"
    exit 0
  fi
fi

# --- Window 1: all (VM01..VM10) ---
tmux new-session -d -s "${SESSION}" "ssh ${SSH_OPTS} ${NETID}@${PREFIX}01${DOMAIN}"
tmux rename-window -t "${SESSION}:0" "all"

for n in $(seq -w 02 10); do
  tmux split-window -t "${SESSION}:all" -v "ssh ${SSH_OPTS} ${NETID}@${PREFIX}${n}${DOMAIN}"
  tmux select-layout -t "${SESSION}:all" tiled
done

# After all 10 panes exist, swap pane 0 (VM01) with the last pane (VM10)
# (If you ever change the count, this stays correct.)
LAST_INDEX="$(tmux list-panes -t "${SESSION}:all" -F '#{pane_index}' | sort -n | tail -1)"
tmux swap-pane -t "${SESSION}:all".0 -s "${SESSION}:all".${LAST_INDEX}

# Helpful: select pane 0 (which now holds VM10 after the swap) OR reselect the one you prefer
# If you want focus on VM01 (now at LAST_INDEX), focus it:
tmux select-pane -t "${SESSION}:all".${LAST_INDEX}

# --- Window 2: workers (VM02..VM10) with broadcast on ---
tmux new-window -t "${SESSION}" -n "workers" "ssh ${SSH_OPTS} ${NETID}@${PREFIX}02${DOMAIN}"
for n in $(seq -w 03 10); do
  tmux split-window -t "${SESSION}:workers" -v "ssh ${SSH_OPTS} ${NETID}@${PREFIX}${n}${DOMAIN}"
  tmux select-layout -t "${SESSION}:workers" tiled
done
tmux set-window-option -t "${SESSION}:workers" synchronize-panes on

# Tips
tmux display-message -t "${SESSION}" "Window 'all': panes VM01..VM10 (VM01 swapped with last). Ctrl-b z to zoom."
tmux display-message -t "${SESSION}" "Window 'workers': VM02..VM10, broadcast ON. Toggle: Ctrl-b : set-window-option synchronize-panes off"

# Attach
tmux select-window -t "${SESSION}:all"
tmux attach -t "${SESSION}"
