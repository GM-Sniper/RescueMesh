#!/usr/bin/env bash
# Lab test scripts (docs/lab-runbook.md): the only place that runs SSH or waits for the operator.
# Called by scripts/lab/lablib.py; not meant to be run by hand.
#
#   pcctl.sh run <description> <command>   run <command> in the repo on one PC
#       PC_MODE=ssh    : over SSH (PC_USER@PC_HOST, key PC_KEY), output to stdout, exit code passed on
#       PC_MODE=manual : print the command and wait until the operator presses Enter
#   pcctl.sh bg <command>                  ssh mode only: run <command> on the PC and stay attached
#                                          (the caller keeps the ssh process; it ends with the command)
#   pcctl.sh prompt <message>              print <message>, wait for Enter (power off / on and the like)
#
# Environment from lablib.py: PC_NAME PC_HOST PC_MODE PC_USER PC_KEY PC_REPO.
set -uo pipefail

ssh_to_pc() {  # ssh_to_pc <remote command>
  ssh -i "$PC_KEY" -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=5 \
      -o ServerAliveCountMax=3 "$PC_USER@$PC_HOST" "cd $PC_REPO && $1"
}

wait_enter() {  # the operator's terminal is stdin
  local _
  read -r _ || true
}

case "${1:-}" in
  run)
    desc="$2"; cmd="$3"
    if [ "$PC_MODE" = ssh ]; then
      ssh_to_pc "$cmd"
      exit $?
    fi
    echo
    echo ">>> MANUAL STEP on $PC_NAME ($PC_HOST): $desc"
    echo ">>> In $PC_REPO on $PC_NAME, run:"
    echo "      $cmd"
    printf '>>> Press Enter here when it has run: '
    wait_enter
    ;;
  bg)
    [ "$PC_MODE" = ssh ] || { echo "pcctl.sh bg needs ssh mode" >&2; exit 2; }
    ssh_to_pc "$2"
    ;;
  prompt)
    echo
    echo ">>> $2"
    printf '>>> Press Enter: '
    wait_enter
    ;;
  *)
    echo "usage: pcctl.sh run <description> <command> | bg <command> | prompt <message>" >&2
    exit 2
    ;;
esac
