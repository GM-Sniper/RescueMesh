#!/usr/bin/env python3
"""Split a failure-pass race run (run_race_failures.sh) into windows and count the outcomes.

  python3 analyze_failure_race.py results/race-fail-4.48

Reads <prefix>-create.json, <prefix>-cas.json and <prefix>-events.json, writes <prefix>-windows.json.

Each trial goes to ONE window, by priority:
  kill    the kill happened while the trial ran, or the trial started within KILL_S after a kill
  rejoin  the restart happened while the trial ran, or the trial started within REJOIN_S after it
  outage  the trial started while the PC was down (after the kill window)
  steady  everything else (all 3 PCs up and settled)
Times are the race container's clock; the event times are read there too (kill = the moment just
before `docker kill`, restart = just before `docker start`).

Per window: trials, double winners, no-winner trials, and why each no-winner trial had no winner:
  all_412            every writer got a real 412 (a false precondition failure)
  412_and_errors     some 412, the rest errors (timeouts, 5xx, connection errors)
  all_errors         no writer got an answer that was 2xx or 412
"""

import json
import sys

KILL_S = 5.0
REJOIN_S = 30.0


def window(t0, t1, events):
    for e in events:
        k = e["kill"][0]
        if t0 <= k < t1 or k <= t0 < k + KILL_S:
            return "kill"
    for e in events:
        r = e["start"][0]
        if t0 <= r < t1 or r <= t0 < r + REJOIN_S:
            return "rejoin"
    for e in events:
        if e["kill"][0] + KILL_S <= t0 < e["start"][0]:
            return "outage"
    return "steady"


def why_none(writers):
    classes = [c for _, c in writers]
    if all(c == "real_412" for c in classes):
        return "all_412"
    if any(c == "real_412" for c in classes):
        return "412_and_errors"
    return "all_errors"


def main():
    prefix = sys.argv[1]
    events = json.load(open(prefix + "-events.json"))
    out = {"events": events, "kill_window_s": KILL_S, "rejoin_window_s": REJOIN_S, "modes": {}}
    for mode in ("create", "cas"):
        data = json.load(open("%s-%s.json" % (prefix, mode)))
        r = data["results"][0]
        win = {w: {"trials": 0, "double": 0, "none": 0, "none_why": {}, "setup_failed": 0}
               for w in ("steady", "kill", "outage", "rejoin")}
        doubles = []
        for t0, t1, n_ok, writers in r["trial_log"]:
            w = win[window(t0, t1, events)]
            if n_ok == -1:  # CAS pre-write failed: no race happened
                w["setup_failed"] += 1
                continue
            w["trials"] += 1
            if n_ok > 1:
                w["double"] += 1
                doubles.append({"window": window(t0, t1, events), "start": t0, "end": t1, "writers": writers})
            elif n_ok == 0:
                w["none"] += 1
                k = why_none(writers)
                w["none_why"][k] = w["none_why"].get(k, 0) + 1
        out["modes"][mode] = {"windows": win, "double_trials": doubles,
                              "total_trials": sum(v["trials"] for v in win.values()),
                              "anomalies_with_detail": [a for a in r["anomalies"] if a["kind"] == "double"]}
    print("SeaweedFS run %s" % prefix)
    print("%-7s %-7s %7s %7s %7s  %s" % ("mode", "window", "trials", "double", "none", "why none"))
    for mode, m in out["modes"].items():
        for w, v in m["windows"].items():
            print("%-7s %-7s %7d %7d %7d  %s%s" % (mode, w, v["trials"], v["double"], v["none"], v["none_why"],
                                                   "  (CAS pre-write failed: %d)" % v["setup_failed"] if v["setup_failed"] else ""))
    with open(prefix + "-windows.json", "w") as f:
        json.dump(out, f, indent=1)
    print("wrote", prefix + "-windows.json")


if __name__ == "__main__":
    main()
