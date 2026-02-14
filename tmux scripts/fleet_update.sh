#!/usr/bin/env bash
set -euo pipefail

# ========= CONFIG =========
NETID="${NETID:-acloh2}"

# Use HTTPS. If you have a Project/Deploy token, set TOKEN and (optionally) BOTUSER.
#   - For Project Access Token, BOTUSER often looks like "project_XXXXX_bot".
#   - If you configured git-credential-store or ~/.netrc on the VMs, you can leave TOKEN empty.
TOKEN="${TOKEN:-glpat-BWHNe3iEZZYaBc_NYByN}"                         # e.g. export TOKEN="glpat-xxxxxxxx"
BOTUSER="${BOTUSER:-oauth2}"               # or project_XXXXX_bot

REPO_HTTPS_BASE="gitlab.engr.illinois.edu/acloh2/gxx.git"
# Build the URL we’ll pass to the remote script
if [[ -n "$TOKEN" ]]; then
  REPO_URL="https://${BOTUSER}:${TOKEN}@${REPO_HTTPS_BASE}"
else
  REPO_URL="https://${REPO_HTTPS_BASE}"
fi

# Hostname pattern
PREFIX="fa25-cs425-88"
DOMAIN=".cs.illinois.edu"

# Optional: per-host SSH options
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new)
REMOTE_RUN="/opt/gxx/tmux-run.sh"
# ==========================

failures=0
for n in $(seq -w 01 10); do
  host="${PREFIX}${n}${DOMAIN}"
  echo "==> ${host}"

  # Ensure the remote runner exists, then run it with REPO_URL
  if ! ssh "${SSH_OPTS[@]}" "${NETID}@${host}" "test -x '${REMOTE_RUN}'"; then
    echo "   ERROR: ${REMOTE_RUN} not found or not executable on ${host}" >&2
    failures=$((failures+1))
    continue
  fi

  # Run the updater (pull/build/run inside tmux on the VM)
  if ! ssh "${SSH_OPTS[@]}" "${NETID}@${host}" "REPO_URL='${REPO_URL}' REPO_DIR=/opt/gxx/app '${REMOTE_RUN}'"; then
    echo "   ERROR: updater failed on ${host}" >&2
    failures=$((failures+1))
    continue
  fi

  echo "   OK"
done

echo
if [[ $failures -gt 0 ]]; then
  echo "Completed with ${failures} failure(s)."
  exit 1
else
  echo "All VMs updated and (re)started."
fi
