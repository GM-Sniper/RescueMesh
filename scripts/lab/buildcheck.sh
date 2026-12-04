#!/bin/bash
# THE REBUILD RULE, steps a) to e), on one machine: run it there (over SSH for a lab PC).
#   buildcheck.sh <role> <expected-commit>     role: control | node | client
# a) fetch, checkout Phase2/unified-demo, pull (config/nodes.lab.toml may differ locally: if it is
#    the ONLY change, it is stashed around the pull and its diff printed);
# b) git status; c) HEAD; d) cargo build --release (its last lines);
# e) every binary the runner uses on this role must be newer than HEAD's commit time; a stale one
#    is reported, its package is cleaned and rebuilt, and checked again.
# Prints "RESULT ok" or "RESULT FAIL: <why>" as its last line.
role=$1; want=$2
[ -f "$HOME/.cargo/env" ] && . "$HOME/.cargo/env"
cd ~/Group3/RescueMesh || { echo "RESULT FAIL: no repo"; exit 1; }
fail() { echo "RESULT FAIL: $*"; exit 1; }
echo "## host $(hostname) ($role) at $(date '+%Y-%m-%d %H:%M:%S')"

echo "### a) fetch, checkout, pull"
git fetch -q origin || fail "git fetch"
changed=$(git status --porcelain --untracked-files=no | awk '{print $2}')
stashed=0
if [ -n "$changed" ]; then
  if [ "$changed" = "config/nodes.lab.toml" ]; then
    echo "local change to config/nodes.lab.toml only (lab addresses): stash, pull, pop. Its diff:"
    echo '```diff'; git diff config/nodes.lab.toml; echo '```'
    git stash -q || fail "git stash"; stashed=1
  else
    echo "OTHER local changes, not touched:"; git status --short --untracked-files=no
    fail "local changes besides config/nodes.lab.toml: $changed"
  fi
fi
git checkout -q Phase2/unified-demo 2>&1 || fail "checkout"
git pull -q --ff-only 2>&1 || fail "git pull"
[ $stashed = 1 ] && { git stash pop -q || fail "stash pop"; }

echo "### b) git status"
st=$(git status --porcelain --untracked-files=no)
if [ -z "$st" ]; then echo "clean"
elif [ "$st" = " M config/nodes.lab.toml" ]; then echo "clean except config/nodes.lab.toml (local lab addresses, allowed)"
else git status --short; fail "working tree not clean"; fi

echo "### c) commit"
head=$(git rev-parse --short HEAD); orig=$(git rev-parse --short origin/Phase2/unified-demo)
echo "HEAD $head, origin/Phase2/unified-demo $orig, expected $want"
[ "$head" = "$orig" ] && [ "$head" = "$want" ] || fail "commit $head is not $want / origin $orig"

echo "### d) cargo build --release"
out=$(cargo build --release 2>&1); rc=$?
echo "$out" | tail -n 3
[ $rc = 0 ] && echo "$out" | tail -n 1 | grep -q "Finished" || fail "cargo build (rc $rc)"

echo "### e) binaries newer than the commit ($(git log -1 --format=%ci))"
ct=$(git log -1 --format=%ct)
case $role in
  node) bins="node inject" ;;
  client) bins="simulator loadgen clockcheck peer" ;;
  control) bins="phase1 phase2" ;;
esac
pkg() { case $1 in node) echo node ;; inject) echo injector ;; peer) echo client ;; *) echo loadgen ;; esac; }
bad=""
for b in $bins; do
  f=target/release/$b
  [ -x "$f" ] || { bad="$bad $b(missing)"; echo "$b MISSING"; continue; }
  mt=$(stat -c %Y "$f")
  if [ "$mt" -le "$ct" ]; then
    echo "$b STALE ($(date -d @"$mt" '+%F %T')): cargo clean -p $(pkg "$b") and rebuild"
    cargo clean --release -q -p "$(pkg "$b")" && cargo build --release -q -p "$(pkg "$b")" 2>&1 | tail -n 2
    mt=$(stat -c %Y "$f")
    [ "$mt" -gt "$ct" ] || { bad="$bad $b"; }
  fi
  echo "$b $(date -d @"$mt" '+%F %T') fresh"
done
[ -z "$bad" ] || fail "stale or missing binaries:$bad"
echo "RESULT ok ($head)"
