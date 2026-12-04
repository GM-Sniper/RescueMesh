#!/usr/bin/env bash
# Start the whole demo from the control PC (the 7th PC) with one command.
#
#   ./scripts/demo-up.sh <ssh-user> [repo-folder-on-lab-PCs]
#   ./scripts/demo-up.sh student ~/Group3/RescueMesh
#
# What it does, in order:
# 1. Login once: for each lab PC that still asks for a password, copies this PC's SSH key there
#    (you type that PC's password one time; after that every ssh is password-less).
# 2. Writes the 6 IPs below into demo/settings.json (keeps any other saved settings).
# 3. Starts the panel (demo/server.py), presses "One-click bring-up" for you
#    (checks the PCs, pushes the config, starts SeaweedFS on N1-N3, starts the 3 nodes),
#    and opens the panel in the browser. Ctrl+C stops the panel (the cluster keeps running;
#    use "Stop everything" in the panel to stop it).
set -euo pipefail

# The lab PCs, in the panel's order: N1 N2 N3 A B C.
N1=10.7.57.207 N2=10.7.57.70 N3=10.7.57.16
CA=10.7.57.240 CB=10.7.57.23 CC=10.7.57.99
IPS="$N1 $N2 $N3 $CA $CB $CC"

[ $# -ge 1 ] || { echo "usage: $0 <ssh-user> [repo-folder]   e.g. $0 student ~/Group3/RescueMesh" >&2; exit 2; }
SSH_USER=$1
REPO=${2:-~/Group3/RescueMesh}   # the folder the project is built in, the same on all 6 PCs
PORT=${PORT:-8080}               # where the panel listens on this PC

cd "$(dirname "$0")/.."          # run from the repo root, wherever the script was called from
PY=$(command -v python3 || command -v python) || { echo "need python3 on this PC" >&2; exit 1; }

# ---- 1. login once ----------------------------------------------------------
KEY=~/.ssh/id_ed25519
[ -f "$KEY" ] || ssh-keygen -t ed25519 -N "" -f "$KEY"   # make a key with no passphrase, once
for ip in $IPS; do
    # BatchMode=yes: fail instead of asking for a password, so this tells us if the key already works
    if ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new "$SSH_USER@$ip" true 2>/dev/null; then
        echo "ok      $ip (key login works)"
    else
        echo "setup   $ip: type this PC's password once"
        # same as ssh-copy-id, but also works on Windows Git Bash, which has no ssh-copy-id
        ssh -o StrictHostKeyChecking=accept-new "$SSH_USER@$ip" \
            'mkdir -p ~/.ssh && chmod 700 ~/.ssh && cat >> ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys' \
            < "$KEY.pub"
        ssh -o BatchMode=yes -o ConnectTimeout=5 "$SSH_USER@$ip" true \
            || { echo "key login to $ip still fails, fix it and rerun" >&2; exit 1; }
    fi
done

# ---- 2. write the IPs into the panel settings -------------------------------
"$PY" - "$SSH_USER" "$REPO" $IPS <<'EOF'
import json, os, sys
user, repo, ips = sys.argv[1], sys.argv[2], sys.argv[3:]
path = "demo/settings.json"
s = json.load(open(path)) if os.path.exists(path) else {}   # keep what was saved before
s.setdefault("ssh", {})["user"] = user
s.setdefault("paths", {})["repo"] = repo
keys = ["n1", "n2", "n3", "ca", "cb", "cc"]                  # same order as the panel's machine list
old = {m.get("key"): m for m in s.get("machines", [])}
s["machines"] = [dict(old.get(k, {}), key=k, ip=ip) for k, ip in zip(keys, ips)]
json.dump(s, open(path, "w"), indent=2)
print("wrote", path)
EOF

# ---- 3. start the panel, bring the cluster up, open the browser -------------
"$PY" demo/server.py --port "$PORT" &
PANEL=$!
trap 'kill $PANEL 2>/dev/null' EXIT        # Ctrl+C on this script also stops the panel
for _ in $(seq 30); do                     # wait up to 15 s for the panel to answer
    curl -s -o /dev/null "http://localhost:$PORT/" && break
    sleep 0.5
done
curl -s -X POST -H 'Content-Type: application/json' -d '{"name":"bringup","params":{}}' \
    "http://localhost:$PORT/api/action" && echo
echo "bring-up started; watch it in the panel: http://localhost:$PORT"
( xdg-open "http://localhost:$PORT" || open "http://localhost:$PORT" || start "http://localhost:$PORT" ) >/dev/null 2>&1 || true
wait $PANEL
