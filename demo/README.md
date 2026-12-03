# RescueMesh demo panel

A web control panel for the Phase 1 and Phase 2 demo on the 6 lab PCs, and the source of the report's
results. It runs on one PC that can SSH to all 6, starts and stops everything, shows the whole system
live, runs the experiment matrix (each scenario repeated r1..r3), gathers every run's logs from the 6 PCs,
and turns them into the report's tables (mean ± SD) and figures. It is tooling only: it runs the
programs the team built and reads the logs they already write.

## Before the demo (once)

1. On every lab PC: the project is built (`cargo build --release`) in the same folder,
   e.g. `~/Group3/RescueMesh`, and the node PCs have the `weed` binary and 100 resources.
2. On the control PC: Python 3.8+ and `ssh`. Log in without a password to each lab PC:
   ```bash
   ssh-keygen                     # once, press Enter for every question
   ssh-copy-id user@<each lab PC IP>
   ```
3. Start the panel and open it in a browser:
   ```bash
   python3 demo/server.py         # then open http://localhost:8090
   ```
   It can run on one of the node PCs (e.g. N1). Not on port 8080: that is SeaweedFS's volume port.

## Using it

- **Setup:** fill in the 6 IPs (and SSH user if it differs), save, then press **One-click bring-up**.
  It checks the PCs, writes `config/demo.toml` on all 6, starts SeaweedFS on N1-N3 and the 3 nodes.
  The Live link column turns green when the panel sees each PC.
- **Cloud (P1):** start load, mute a node, put CPU stress on a node, run the duplicate test and the
  state check. Everything on screen comes from the live logs.
- **Demo Script:** the 8 acts of the demo with what to say, the buttons, and checks that tick themselves.
- **Consoles:** the output of every command the panel ran, per PC, and each PC's live log.
- **Peers (P2):** the named clients (`config/clients/*.toml`: hospital, clinic, fire station, shelter)
  run on the client PCs (Setup: which PC runs which) and are driven from their cards: need, use,
  renew, release, revoke, query, incident, cut off, reconnect, kill, any command. The zone map draws
  each grant, refusal, note and incident summary as it happens. Above it: the three directory copies
  (entries and digest; "identical" when all 3 agree), discovery latency, peer calls, the simulator's
  needs, duplicates, reconnects and conflicts. Buttons to mute a node and stop the storage.
- **Experiments:** tick scenarios of the test matrix (baseline, node stopped, node PC power cut,
  storage stopped, client churn, scale 100/200/300, hop limit 2/3/4 (refused until the simulator
  has a `--hop-limit` flag), Phase 1 on the final build),
  set the repeats and the length, and **Run queue**. Each run: clock offsets before (N8), the
  simulator on the 3 client PCs (or loadgen), the fault at its time, wait, clock offsets after, then
  every log from the 6 PCs into `results/<scenario>-rN/` (node logs trimmed to the run's time window).
  **Same build on all 6?** checks the commit everywhere; **Collect** gathers a run started elsewhere.
- **Results:** pick run folders (a whole group = its repeats). One table with every metric, as mean ±
  SD over each scenario's repeats (several scenarios side by side), warnings when runs did not run
  under the same conditions, the report figures (SVG/PNG each), **Run official tools** (P6's
  `phase2`/`phase1`, P4's `scripts/directory_metrics.py`), and **Export for report**: a folder in
  `results/reports/` with `README.md` (the tables), `metrics.csv`, `figures/` and `tools/`.
  A link to one result set: `http://localhost:8090/?runs=baseline-r1,baseline-r2,baseline-r3#results`.
  The same numbers without the panel: `python3 demo/results.py results/baseline-r1 results/baseline-r2 ...`.

Each **Start load** uses fresh seeds, so no wipe is needed between demo runs.
If the page shows "panel server unreachable" behind a proxy, open `http://localhost:8090/?poll`.

## Files

| file | what it does |
|---|---|
| `server.py` | settings, SSH commands, joins the live data, serves the page |
| `agent.py` | sent over SSH to each lab PC; streams new log rows and CPU/memory once a second |
| `phase2.py` | Phase 2: live data, the named clients over SSH, the experiment queue, collecting a run |
| `results.py` | reads run folders: every metric, figure data, mean ± SD, the report bundle |
| `static/` | the page (`index.html`, `style.css`, `app.js`, `p2.js`, `results.js`, `charts.js`) |
| `settings.json` | your saved settings (created on first save, not committed) |
| `collected/` | logs downloaded with **Collect logs** |
