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

## Tabs

The menu shows **Phase 2** (the live view, opened first), **Phase 2 Story** (the guided demo) and
**Legacy P1** (the Phase 1 cloud view, kept for reference). The other pages are off the menu but
still open by URL: `#setup`, `#console`, `#exp`, `#results`, `#run`, `#script`
(e.g. `http://localhost:8090/#setup`).

## The Phase 2 demo: the Story tab

A five-minute guided demo of Phase 2 made to be shown on a projector (it covers the spec's Phase 2 scenarios 5 to 9, on top of the Phase 1 cloud), in two parts: **one incident end to end**,
then **one showcase per Phase 2 scenario (5 to 9)**. Open `http://localhost:8090/#story` (keys:
**Enter** runs the step, **← →** move between steps and through the incident's stages, **N** speaker
notes, **F** full screen, **R** replays).

**▶ Play all** (or **P**) runs the whole story by itself: each step is shown, run, and left on screen
long enough to read (the incident's 6 stages play in turn), then the next one starts; about 3 minutes.
The scene is only set up if it is not ready. Clicking a step, ← / → or P stops it, and a step that
fails stops it with a message. `?auto#story` starts it when the page opens.

| Step | What happens | What the audience sees |
|---|---|---|
| ★ The scene (press it before the audience arrives, ~1 min) | Fresh cloud nodes with no resources of their own (every resource is a client's), the 4 named clients, then a quiet crowd of 300 simulated responders of which 30% own a resource (both numbers can be set). The named clients are placed in the zone nearest the centre that has no simulated ambulance owner, so the hospital is the one ambulance the others ask first | The city grid with the crowd by zone, the 4 organisations, the 3 directory copies with the same entries and digest |
| 1 A fire, end to end | The shelter reports a fire (`incident fire 8`): one command runs the whole workflow | Replayed in 6 stages that play by themselves (or with → / ←): **Report** to all 3 nodes, **Election** (each node's bid, the winner, how long it took), **Plan** (the recommended resources and their types), **Find the owners** in the directory, **Lease** from each owner directly (fallbacks shown), **Tell the zone** (the gossip replay below) |
| 2 Resolved | The shelter resolves the incident: its leases are released and the cloud closes it. An incident also closes itself 15 s after it was reported (its leases last 10 s); the step then says so | The lease links go and each owner shows "returned" |
| 5 Discovery | The shelter asks the directory who is online, who is in its zone and who owns an ambulance; then the clinic moves to the far corner and back | The numbers and the nodes that answered, every ambulance owner ringed, the shelter's zone outlined, and how long the move took to reach all 3 directory copies (the same new digest) |
| 6 Borrow & renew | The fire station asks the hospital directly and gets a 20 s lease, then renews it 5 s later (20 s more, version v1 → v2) | A green lease link with its countdown, which jumps up on the renewal; each version of the assignment recorded on 3/3 nodes |
| 6 Gossip | The fire station sends an update to its zone | A replay of the real spread, hop by hop: who passed it to whom (the senders' peer-call logs), the repeats dropped, the clients not reached, the coverage and real time |
| 7 Offline | The shelter borrows the hospital's ambulance (20 s), goes offline for 16 s and uses it offline (logged, speculative); meanwhile the hospital takes it back (a note waits in the cloud) and lends it to the fire station; on reconnect the shelter handles the note first, then its check flags the clash | The four phases ticking, the note waiting, then IN_RECONCILIATION (the hospital flags it too) |
| 8 Conflict | The shelter and the fire station claim the hospital's ambulance at the same moment | One lease, one "busy" refusal, the loser served by the next nearest owner |
| 9 Scale | Reads the live directory numbers | The lab measurements from 100 to 600 clients (discovery p50/p95, node CPU, gossip coverage) next to the live numbers |

Text on the page changes without popping: a new caption fades in once, and nothing pulses.
It only sends the peer program's own commands and reads what the programs print and log; nothing
is killed. Each step ticks its own checks and can be run again. Everything is in one run folder
(`results/story-<date>-<time>/` on the client PCs), so its logs can be collected like any run.
`?step=3#story` opens a step directly; `?step=1&stage=2#story` holds one stage of the incident.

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
| `story.py` | the Story tab's steps (the Phase 2 demo) |
| `results.py` | reads run folders: every metric, figure data, mean ± SD, the report bundle |
| `static/` | the page (`index.html`, `style.css`, `app.js`, `p2.js`, `results.js`, `charts.js`, `story.js`) |
| `settings.json` | your saved settings (created on first save, not committed) |
| `collected/` | logs downloaded with **Collect logs** |
