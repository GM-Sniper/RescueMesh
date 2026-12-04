#!/bin/bash
# THE REBUILD RULE on all 7 machines, one by one (control PC, nodes 1-3, clients A-C), then
# testplan.py check (step f). Appends everything to results/BUILD-CHECKS.md.
#   scripts/lab/buildcheck_all.sh "<why this check>"
# Exit status 0 only if every machine passed and the check shows one commit everywhere.
cd "$(dirname "$0")/../.." || exit 1
mkdir -p results
OUT=results/BUILD-CHECKS.md
want=$(git rev-parse --short origin/Phase2/unified-demo)
[ -f "$OUT" ] || printf '# Build checks (THE REBUILD RULE)\n\nEach section: steps a) to e) on every machine, then `testplan.py check` (step f).\n' > "$OUT"
{
  echo; echo "---"; echo
  echo "# Check at $(date '+%Y-%m-%d %H:%M:%S'): ${1:-no reason given}"
  echo "Expected commit: $want (origin/Phase2/unified-demo)"
} >> "$OUT"
ok=1
run() {  # name, role, ssh target ("" = this PC)
  echo; echo "## $1"
  if [ -z "$3" ]; then bash scripts/lab/buildcheck.sh "$2" "$want" 2>&1
  else ssh -o BatchMode=yes -o ConnectTimeout=10 "$3" "bash -s $2 $want" < scripts/lab/buildcheck.sh 2>&1; fi
}
for m in "control PC|control|" "Node 1|node|cse1@10.7.57.207" "Node 2|node|cse1@10.7.57.70" "Node 3|node|cse1@10.7.57.16" \
         "Client A|client|cse1@10.7.57.240" "Client B|client|cse1@10.7.57.23" "Client C|client|cse1@10.7.57.99"; do
  IFS='|' read -r name role target <<< "$m"
  res=$(run "$name" "$role" "$target")
  echo "$res" >> "$OUT"
  last=$(echo "$res" | tail -n 1)
  echo "$name: $last"
  case $last in "RESULT ok"*) ;; *) ok=0 ;; esac
done
echo; echo "## f) testplan.py check" >> "$OUT"
chk=$(python3 scripts/lab/testplan.py check 2>&1); rc=$?
{ echo '```'; echo "$chk" | sed 's/^\[[0-9:]*\] //'; echo '```'; } >> "$OUT"
echo "$chk" | grep -qE "uncommitted|MISSING" && ok=0
echo "$chk" | grep -q "same commit on all 6: yes ($want)" || ok=0
[ $rc = 0 ] || ok=0
verdict=$([ $ok = 1 ] && echo "ALL PASSED on $want" || echo "FAILED: see above")
echo; echo "**Result: $verdict**" >> "$OUT"
echo "check f): $(echo "$chk" | grep 'same commit')"
echo "$verdict"
[ $ok = 1 ]
