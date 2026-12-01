# Lab runbook: storage and directory tests (six-PC lab)

Scripts: `scripts/lab/` (branch `p4/lab-scripts`). Config: `config/lab.toml`. Results: `results/<run_id>/`.

| Test | Script | Question |
|---|---|---|
| N1 | `n1_race.py` | Do 24 concurrent conditional PUTs on one key, through the 3 gateways, always have exactly one winner? With all PCs up, and with one PC's SeaweedFS SIGKILLed. Both create-if-absent and `If-Match`. |
| N2 | `n2_stale.py` | After a write through gateway 1 returns, does an immediate read through gateways 2 and 3 see it? |
| N3 / Fix 2 | `n3_outage.py` | One PC loses power under load: how long is storage unavailable (two windows), and is any acknowledged write lost? |
| Storage stopped | `storage_stopped.py` | With SeaweedFS SIGKILLed on all 3 PCs, do Queries and new Registrations still work, and does the backup catch up afterwards? |
| Rebuild | `rebuild.py` | One node is SIGKILLed and restarted: how long until all 3 directory digests match? |
| Max clients (optional) | `max_clients.py` | How many clients does the directory handle (1,000 → 10,000) before Query p99 > 1 s, a Register fails or heartbeat errors exceed 1%? |

Every script repeats its test 3 times by default (`--repeats`). It writes raw rows plus `summary.json` and `summary.md` (raw values, mean, sample SD, min–max over the repeats). Every count, rate and repeat number has a flag; `--help` lists them.

---

## 1. Before the lab day (once)

1. **Config.** Copy `config/lab.example.toml` to `config/lab.toml` and fill in every `REPLACE-ME` (it is gitignored). The scripts refuse to run while one is left. Copy the filled file to every client PC.

   | Field | Per PC | Meaning |
   |---|---|---|
   | `name`, `role` | all | `PC1`..`PC3` are `cloud`; `A`, `B`, `C` are `client` |
   | `host` | all | IPv4 address |
   | `mode` | all | `ssh`: the scripts run that PC's commands over SSH. `manual`: they print the command and wait for Enter |
   | `user`, `key`, `repo` | all | SSH user, private key on the PC that runs the scripts, repo checkout on that PC |
   | `seaweed_dir`, `weed_bin` | cloud | `SEAWEED_DIR` and `WEED_BIN` of `scripts/lab-seaweedfs.sh` |
   | `gateway`, `master` | cloud | S3 gateway (`:8333`) and SeaweedFS master (`:9333`) URLs |
   | `node_grpc`, `node_id` | cloud | the RescueMesh node (Directory gRPC, `:50051`) |
   | `node_kill`, `node_start` | cloud | Rebuild only: how to hard-kill and start that PC's node, run in its repo |

   Other sections:
   - `[buckets]`: the app bucket (never touched), plus one test bucket per test (must start with `lab-`).
   - `[n1] stop_pc` (default PC3) and `agent_port`.
   - `[n3] victim` (`leader`, `non-leader` or a PC name).
   - `[rebuild] victim` (default PC3).
   - `[tools]`: `python` on the client PCs, and the path of `dirtool`.
2. **SSH** (only for PCs with `mode = "ssh"`). From the PC that runs the scripts, `ssh -i <key> <user>@<host> true` must work with no password prompt for every such PC. The scripts use `BatchMode=yes`, so a password prompt fails at once.
3. **Python** 3.8+ on every client PC, standard library only (no `pip`). Bash runs only `scripts/lab/pcctl.sh`, for SSH and the prompts.
4. **dirtool** (Storage stopped, Rebuild and Max clients; on the PC that runs the scripts, and on all 3 client PCs for `max_clients.py --layout split`). It needs `p4/directory` merged into this branch first:
   ```bash
   cargo build --release --manifest-path scripts/lab/dirtool/Cargo.toml --features d23
   ```
   - It is its own cargo workspace: building it changes nothing in the repo's `Cargo.toml` or `Cargo.lock`.
   - `--features d23` asks each node for its own digest (`DirectorySync.Digest`). Without the feature, or when a node answers Unimplemented, dirtool hashes that node's Query answer instead.
   - Every digest poll records which source it used.
5. **Open ports** to the client PCs: 8333 (gateways), 9333 (masters, for the Raft leader), 9327 (gateway metrics, Max clients), 50051 (nodes), 7701 and 7702 on the client PCs (N1 and max-clients agents).

## 2. On the day

### Step 0: SeaweedFS 4.56 on all 3 PCs (≈10 min, both versions)

Every test runs on 4.56. The upgrade from 4.48 is necessary (`docs/p4-storage-investigation.md`). The 3 PCs go down and come back **together**: never run mixed versions, and never wipe one PC while the others run. The full checklist is "Upgrading from 4.48" in `docs/lab-bringup.md`. In short, do each step on **all 3** cloud PCs before the next:

1. Stop the RescueMesh node (Ctrl+C).
2. `./scripts/lab-seaweedfs.sh wipe`. This stops master, volume, filer and gateway and deletes `~/rescuemesh-seaweed` (test data only). `./scripts/lab-seaweedfs.sh status` must show 4 × `NOT running`.
3. `git pull`, then `grep '^SEAWEEDFS_VERSION' scripts/lab-seaweedfs.sh` must show `SEAWEEDFS_VERSION=4.56`.
4. `./scripts/lab-seaweedfs.sh download`. It must print `OK` twice and end with `weed 4.56 (604d39101): OK, pinned version`.
5. Start all 3 within about 8 s of each other (one person says "go"): `./scripts/lab-seaweedfs.sh start <THIS-PC-IP> $IP1,$IP2,$IP3`.
6. Check on each PC with `./scripts/lab-seaweedfs.sh version`, then check the **running** version from any PC:
   ```bash
   for ip in $IP1 $IP2 $IP3; do echo "$ip: $(curl -s http://$ip:9333/dir/status | grep -o '"Version":"[^"]*"')"; done
   # every line must say:  "Version":"30GB 4.56 604d39101"
   ```
   A PC that shows another version is not upgraded. Stop all 3 and start from step 2 again.

### Start state (≈5 min, both versions)

1. From the PC that runs the scripts, `curl -s -o /dev/null -w '%{http_code}
' http://<ip>:8333/` must give 200 for all 3 PCs.
2. Nodes:
   - For N1, N2 and N3, keep the RescueMesh nodes stopped and send no client load, so only the test talks to SeaweedFS.
   - Storage stopped and Rebuild need the nodes running with `[shared_state] backend = "s3"` and the memory-first directory. Start them just before step 3.
3. Write down the start time, `git rev-parse HEAD` on every PC, and which PC runs the scripts.

Every script prints the plan and asks "Start the test?" (`--yes` skips it). Prompts starting with `>>>` wait for Enter.

## 3. Order and time

The order runs the least disruptive tests first and leaves the power cuts for last, since a PC that does not come back would end the day.

| Step | Short version (~1.0–1.1 h) | Est. | Full version | Est. |
|---|---|---|---|---|
| 0 SeaweedFS 4.56 | Section 2, step 0 | 10 min | Section 2, step 0 | 10 min |
| Start state | Section 2 | 5 min | Section 2 | 5 min |
| 1 N2 | `n2_stale.py --repeats 1 --tag short` | 2 min | `n2_stale.py --tag full` | 5 min |
| 2 N1 | `n1_race.py --layout split --rounds 100 --repeats 1 --tag short` (`--parallel 5`, `--timeout 20` are the defaults) | ~9 min | `n1_race.py --layout split --rounds 300 --tag full` (3 repeats) | ~76 min |
| 3 Storage stopped | `storage_stopped.py --tag short` (3 repeats) | 9 min | `storage_stopped.py --tag full` | 9 min |
| 4 Rebuild | `rebuild.py --tag short` (3 repeats) | 5 min | `rebuild.py --tag full` | 5 min |
| 4b Max clients (**optional**) | not in the short version | – | `max_clients.py --layout split --tag full` (3 repeats) | 20–35 min |
| 5 N3, leader | `n3_outage.py --victim leader --tag short-leader` (3 repeats) | 20–25 min | `n3_outage.py --victim leader --tag full-leader` | 20–25 min |
| 6 N3, non-leader | not in the short version | – | `n3_outage.py --victim non-leader --tag full-nonleader` | 20–25 min |
| **Total** | | **~1.0–1.1 h** (N1 ~9 min + the rest 51–56 min) | | **~2.5–2.7 h** (N1 ~76 min + the rest 74–84 min; +20–35 min with step 4b) |

Run every command from the repo root as `python3 scripts/lab/<script> …`.

Steps 3, 4 and 4b run only once `p4/directory` is merged in and dirtool is built (Section 1.4).

**How the estimates were made.** They are estimates, not measurements:
- **N1** (calibrated Dec 1 on **one machine with local Docker**: `deploy/seaweedfs-docker`, SeaweedFS 4.56, `--layout single`, 24 writers, 20 rounds per mode per phase, `--timeout 20`, a fresh cluster per run, PC3 = one container `docker kill`ed; raw: `D:\Temp\storage-scratch
1-calib2\`). Measured with **`--parallel 5`** (the default): per batch of 5 rounds 5.6 s (all-up create), 6.1 s (all-up cas), 6.1 s (one-down create), 6.6 s (one-down cas), i.e. **1.13 / 1.22 / 1.22 / 1.32 s per round**, 4.9 s for one round of each of the 4 modes; 0 timeouts, 80 of 80 rounds `pass`, every read-back the winner's; slowest writer answer 12.1 s. Per repeat add about 50 s (bucket reset, kill, two 10 s settles, restart). Short: 100 × 4.9 s + 50 s ≈ 9 min; full: 3 × (300 × 4.9 s + 50 s) ≈ 76 min. For comparison, `--parallel 1` took 15.8 / 18.0 / 15.9 / 15.9 s per round, and 21 writers still timed out at 20 s (12 of 80 rounds `inconclusive`): with one race at a time the losers' 412s come in 1 s steps out to 20 s and beyond, so **do not run N1 with `--parallel 1`** (if you must, use `--timeout 30`). Parallel rounds did not slow each other down; why one round alone is slower was not investigated. The lab runs `--layout split` over the network, so check the pace on the first progress line (`wall s per round` in `mode_done`). Known quirk: in the first create batch after the bucket reset, PC2's and PC3's gateways answered **403** to their 16 writers (the new bucket had not reached their filers yet), so those rounds raced only PC1's 8 writers. A 403 writes nothing, so the verdict stays right, but those rounds are weaker races; it never happened after the first batch.
1-calib\`): measured seconds per round, mean: all-up create **9.74**, all-up cas **8.69**, one-down create **11.88**, one-down cas **12.05**, so **42.4 s for one round of each of the 4 modes** (the old estimate assumed 4 × 1.0 s). The whole run (200 rounds, kill, 10 s settles, restart) took 36.1 min; 200 of 200 rounds had exactly one winner. Why so slow: the losers of a round get their 412s one at a time, about 1 s apart, **across all three gateways** (SeaweedFS 4.56 lock retry, not CPU: the containers sat at about 2% CPU), so 24 writers always run into the 10 s per-PUT `--timeout`; the writers still waiting then count as `timeout` (on average 6.3 per round in all-up create, 3.8 in cas, 4.4 with PC3 down, plus 8 `client_error` for the writers aimed at the dead gateway). A round therefore lasts about `--timeout` (10 s; about 12 s with one PC down). Short version: 500 × 42.4 s ≈ 5.9 h; full: 3 × 1,000 × 42.4 s ≈ 35 h. **Neither fits the lab session as written**: at this pace `--rounds 100` is about 71 min per repeat and `--rounds 50` about 35 min. The lab network may change the pace a little, but the 1 s lock steps and the timeout cap come from SeaweedFS and the script, so expect about the same; check the first progress line.
- **N2**: about 20–40 ms per iteration.
- **N3**: about 6–8 min per repeat, mostly the PC's boot. The rest is warm-up 20 s, down 30 s, SeaweedFS start ~20 s, tail 30 s, read-back 1–2 min.
- **Storage stopped**: about 3 min per repeat.
- **Rebuild**: about 1 min per repeat.
- **Max clients**: 2–3 min per step (Register, a 60 s hold, Deregister, a 15 s pause), so 7–12 min per repeat when all 4 steps pass. Registering 10,000 clients has not been timed; a run that stops early is shorter.

---

## 4. The tests

### N1: race (`n1_race.py`)

```bash
python3 scripts/lab/n1_race.py --layout split [--rounds 300] [--parallel 5] [--timeout 20] [--repeats 3]
```
- **Layout.**
  - `--layout split`: writers 0–7 run on client PC A, 8–15 on B, 16–23 on C. Writer *i* uses the gateway of cloud PC *i* mod 3, so 8 per gateway. The script starts an agent on each client PC: over SSH, or it prints `python3 scripts/lab/n1_race.py agent --port 7701` for you to run there. For each round it sends the key, waits until all 24 writers are connected and waiting, then sends "go" to the 3 agents. No clocks are compared between PCs.
  - `--layout single`: all 24 writers run on this PC, still through all 3 gateways.

  The layout is recorded in `meta.json` and in the summary.
- **Parallel rounds** (`--parallel K`, default 5): each batch runs K independent rounds at once, each on its own key, each a full 24-writer race (24 × K writer connections in all). SeaweedFS's conditional-write lock is per key, so the rounds don't wait on each other. Results and verdicts stay per round.
- **Every writer's final answer is collected**: the per-PUT `--timeout` defaults to 20 s, longer than the last loser's 412 (about 1 s per loser on 4.56). A round ends when its last writer answers. A writer that still times out (or whose connection broke after it sent) is an **unknown outcome**: it may have got a 2xx we never saw. Writers aimed at the stopped PC in `one-down` are counted apart as failed, not unknown (that SeaweedFS is confirmed down for the whole phase).
- **Read-back after each round**: the key is read (through the winner's gateway first; a 404 or the initial object is retried for up to `--readback-s`, 5 s) and the stored object must be the observed winner's (each writer's body names it).
- **Verdict per round**: `pass` (exactly 1 winner, its object read back, no unknown outcome); `fail` (2+ winners, or another writer's object stored); `inconclusive` (no fail, but unknown outcomes or no read-back; **not a pass**); `no_winner` (0 winners, nothing unknown).
- **Per repeat**: reset `lab-n1`, then phase `all-up` (create, then cas, `--rounds` each). Then phase `one-down`: SeaweedFS on `[n1] stop_pc` is SIGKILLed (`pkill -KILL` of the supervisors and every weed server on that PC, never `lab-seaweedfs.sh stop`), the same rounds run again, and SeaweedFS is started on it again. `--phase` runs only one phase.
- **You do**: nothing in ssh mode. In manual mode, run the printed kill and start commands on that PC.
- **Raw**: `rounds.jsonl`, one row per round:
  - repeat, phase, mode, round, batch, key, number of winners, the verdict;
  - each winner's writer index and gateway;
  - every writer's `[index, gateway, status, class, ms]`.
  - the unknown outcomes and the read-back (stored writer, gateway, how long it waited).

  A round that is not `pass` also gets the error texts and the object's ETag through every live gateway.
- **Record**: from `summary.md`, the overall verdicts, then for each phase and mode: pass / fail / inconclusive / no winner, the rounds with 0, 1 and 2+ winners, unknown outcomes, read-back mismatches, the win share per gateway, and the time per round and per batch. With 0 failed rounds, the summary gives the rule-of-three bound over the `pass` rounds (rate < 3/N at 95%); inconclusive rounds do not count towards N.

### N2: stale reads (`n2_stale.py`)

```bash
python3 scripts/lab/n2_stale.py [--iterations 2000] [--repeats 3]
```
- **Per iteration**:
  - A fresh key is created through the first cloud PC's gateway (`If-None-Match: *`).
  - As soon as the PUT returns, one GET goes to each other gateway at the same time, with no retry.
  - Stale is counted as **404** or **wrong bytes**, separately. A stale read is then retried every 50 ms for up to 5 s, and its lag is recorded.
- **You do**: nothing.
- **Raw**: `iterations.jsonl`.
- **Record**: stale count and rate per reading gateway (404 and wrong bytes), lag p50/p99/max, "never fresh in 5 s".

### N3 / Fix 2: power off under load (`n3_outage.py`)

```bash
python3 scripts/lab/n3_outage.py --victim leader      [--rate 30] [--repeats 3]
python3 scripts/lab/n3_outage.py --victim non-leader
```
- **Load**: create-if-absent writes through all 3 gateways, `--rate` in total (default 30/s, 10 per gateway). Each gateway also gets a probe: every 0.25 s it reads 20 objects.
- **Per repeat**:
  1. After 20 s of load, the master Raft leader is read from `/cluster/status`. It is recorded with the chosen victim.
  2. The prompt says **POWER OFF PCx NOW**: pull the plug (no clean shutdown), then press Enter.
  3. After `--down-s` (30 s), the prompt says **POWER ON**. Press Enter once the PC has booted.
  4. SeaweedFS is started on it (SSH, or you run the printed command).
  5. The load stops once every gateway has had no failure for 30 s.
  6. Every write is read back through the other two gateways.
- **Outage moment**: the end of the victim gateway's last successful request. Your Enter is recorded too (`enter_minus_t_down_s`).
- **Windows, both from the outage moment**:
  - `live_window_s`: until the two other gateways answered every read and write again.
  - `rejoin_window_s`: until the victim's gateway did. This window includes your boot time; `rejoin_from_weed_start_s` counts it from the SeaweedFS start.
- **Loss**: `acked_lost` = acknowledged writes that no other gateway returns with the right bytes. **This must be 0.**
  - Writes that timed out are **unknown outcome**, reported as present or absent. They are not loss.
  - Other failed writes (connection refused, 5xx) are reported apart.
- **Raw**: `writes.jsonl`, `probes.jsonl`, `readback.jsonl` (every object that did not read back fine), `events.jsonl`.
- **Record**:
  - leader at kill, victim, role;
  - both windows;
  - acked, lost, unknown present/absent;
  - anything odd: a PC that took long to boot, or a prompt answered late.
- **After N3**, the victim PC's RescueMesh node is down: start it again before any later test that needs nodes.

### Storage stopped (`storage_stopped.py`)

Needs the memory-first directory, nodes on the `s3` backend, and dirtool.

```bash
python3 scripts/lab/storage_stopped.py [--clients 50] [--outage-s 60] [--repeats 3]
```
- **Per repeat**:
  1. 50 fake clients register through dirtool and heartbeat. Each is P1's Presence client: Register to all 3 nodes, a heartbeat every 10 s, and a re-Register on UNKNOWN. Every node's Query must show them.
  2. SeaweedFS is SIGKILLed on **all 3** cloud PCs together (SSH in parallel, or one prompt listing the 3 commands).
  3. During the outage, 50 new clients register. From the moment those Registers return, every node is polled every 10 ms until all 100 are present on all 3 (the **propagation gap**). Then, from the grace period (`--grace-ms`, 1,000 ms) after the Registers returned, each node is queried on its own every 1 s for 60 s.
  4. SeaweedFS is started on all 3 PCs.
  5. Catch-up: every 1 s, each client's stored record (`directory/<id>` in the app bucket, read only) is compared with all 3 nodes' memory (epoch and suspect flag).
  6. The clients deregister.

  Client ids: `--first-client-id` (600000) + 1000 per repeat.
- **Works** = every Register during the outage returned OK **and**, after the grace period, every Query returned OK with all 100 clients **and** the propagation gap was not longer than the grace period. The summary names the reason for any failed repeat.
- **Propagation gap**: reported as its own number, with how many clients were missing at the first poll, and the same gap for step 1's Registers (storage up) for comparison. Why it exists: a Register returns at the first node's OK and the other nodes get it a moment later. That happens with the storage up too: it is the normal "copies agree once the Register reaches each node" behaviour, not an effect of the storage being down.
- **Catch-up pass** = match within 30 s of the gateways answering again.
- **Raw**: `registers.jsonl`, `propagation.jsonl` (every 10 ms poll), `queries.jsonl`, `catchup.jsonl`, `dirtool.stderr`.
- **Record**: works (per repeat, with the reason if not), failed Registers, propagation gap (outage and storage up), failed or incomplete Queries, catch-up seconds.

### Rebuild (`rebuild.py`)

Needs the memory-first directory with its sync, the nodes, and dirtool.

```bash
python3 scripts/lab/rebuild.py [--clients 300] [--repeats 3]
```
- **Per repeat**:
  1. 300 fake clients register and heartbeat, and all 3 digests must match.
  2. The node on `[rebuild] victim` is SIGKILLed with its `node_kill` command.
  3. While it is down, 20 new clients register and 10 deregister.
  4. Digest polling every 100 ms starts, then the node is started again with `node_start`.
  5. Clean-up: the remaining clients deregister.

  Client ids: 700000 + 1000 per repeat.
- **Timing**:
  - `time_to_match_s`: from the start command returning until all 3 digests are equal and every node is ready.
  - `time_to_match_from_answer_s`: from the restarted node's first answer until the same match.
  - `boot_s`: start command → first answer.

  In manual mode the first figure starts at your Enter, which is after you started the node; use the second.
- **Raw**: `digests.jsonl` (every poll: per node ok, ready, source, digest, entries, tombstones), `registers.jsonl`.
- **Record**: both match times, digest source (`node` or `query`), victim count after vs expected (`clients + new - deregistered`).

### Max clients, optional (`max_clients.py`)

Needs the memory-first directory, the nodes, and dirtool (on every client PC for `--layout split`). Full version only.

```bash
python3 scripts/lab/max_clients.py --layout split [--steps 1000,2000,5000,10000] [--hold-s 60] [--query-rate 50] [--repeats 3]
```
- **Before it**: each fake client keeps its own connections to the 3 nodes (3 sockets, like a real client), so 10,000 clients mean about 10,000 connections per node. In the shell that starts each node, run `ulimit -n 65536` first, then start the node. Otherwise a large step fails at the open-file limit, not at the directory's capacity. The agents raise their own limit. With `--layout single`, run `ulimit -n 65536` in the script's shell too.
- **Layout**:
  - `--layout split` spreads the clients evenly over the 3 client PCs. An agent per client PC runs its own dirtool: the script starts it over SSH, or prints `python3 scripts/lab/max_clients.py agent --port 7702` for you.
  - `--layout single` runs every client in one dirtool on this PC.

  The layout is in the summary.
- **Per step**:
  1. Register all clients (IDs from 800000).
  2. Hold for 60 s: the clients heartbeat to all 3 nodes every 10 s, and Queries run at 50/s in total, round-robin over the 3 nodes and the load PCs. A Query returns only the count.
  3. Deregister all clients, then pause 15 s.

  A step passes when every Register succeeded, Query p99 ≤ 1 s and heartbeat errors ≤ 1%. A failed Query counts as slower than any answer. A heartbeat error is any answer that was not OK: UNKNOWN, IGNORED, silent or failed. The run stops at the first failing step, and **the last passing step is the max**. If every step passes, the summary says the max is at least the last step.
- **Raw**: `steps.jsonl` (one row per step), `queries.jsonl` (every Query).
- **Record per step**:
  - Register success rate;
  - Query p50/p95/p99;
  - heartbeat errors;
  - each node's entry count;
  - S3 requests/s, the sum of `SeaweedFS_s3_request_total` over the 3 gateways from the `metrics` URLs in the config (port 9327: `lab-seaweedfs.sh` starts the gateways with `-metricsPort=9327`; empty if a URL is missing or does not answer);
  - the load PCs' CPU % (Linux);
  - the max per repeat and the reason the last step failed.

---

## 5. Results and what to bring back

- Each run goes to `results/<test>-<YYYYMMDD-HHMMSS>[-<tag>]/` (gitignored). The scripts never overwrite or delete a run folder.
- Each folder holds:
  - `meta.json`: arguments, git commit and branch, start time, PC that ran it;
  - `lab.toml`: a copy of the config;
  - `events.jsonl`: every kill, start, prompt and phase, with this PC's clock;
  - the raw `*.jsonl` files;
  - `summary.json` and `summary.md`.
- At the end of the day, copy every `results/` folder off the PC that ran the scripts (and `agent-*.log` for N1 split).
- Note per run, in the team notes:

| Run ID | Test, version (short/full) | PC that ran it | Victim / stop PC | Anything odd (late prompt, slow boot, a script stopped with an error) |
|---|---|---|---|---|

**Resetting.** Between repeats the scripts reset only their own `lab-*` test bucket, with `weed shell s3.bucket.delete` on PC1. They refuse any bucket not starting with `lab-` and the app bucket. To clean up by hand after the day:
```bash
echo "s3.bucket.delete -name lab-n1" | ./weed shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888   # and lab-n2, lab-n3
```

## 6. If something goes wrong

| What you see | What it means / what to do |
|---|---|
| `... still has REPLACE-ME` | fill in `config/lab.toml` |
| `not all 3 gateways answer` | SeaweedFS is not up on every cloud PC: `./scripts/lab-seaweedfs.sh status` on each |
| `gateway still answers 60 s after the kill` | the kill did not hit SeaweedFS on that PC: check `seaweed_dir`, run the printed command by hand |
| `cannot reach the n1 agent on X` | the agent is not running on client PC X, or port 7701 is closed |
| `dirtool not found` | build it (Section 1.4); needs `p4/directory` merged |
| `the 3 digests did not match ... before the kill` | the nodes disagree before the test starts; check `digests.jsonl` and the node logs |
| A script stops in the middle | the run folder keeps every row written so far; start a new run (new run_id) |

## 7. Dry run without the lab

`scripts/lab/dryrun/` lets every script run end to end on one machine: Linux, or Windows with Git Bash on the PATH. Use it to check the plumbing after a change: prompts, kills, phases, raw rows, summaries. It is **not** SeaweedFS, so the numbers mean nothing.

| File | What it is |
|---|---|
| `fake_s3.py` | A fake 3-PC SeaweedFS: S3 gateways on `127.0.0.1-3:18333` (conditional PUTs, 412/404), masters on `:19333` (`/cluster/status`), a control port on `127.0.0.1:19900`. `--lag-ms/--lag-prob` makes N2 see stale reads; `--double-prob` makes N1 see double winners |
| `fake_operator.py` | Plays the operator. It runs one script with its output piped and answers every prompt by doing the step locally: SIGKILL/start SeaweedFS = drop/restore a fake gateway, power off = the gateway stops answering, bucket reset, the N1 and max-clients agents on `127.0.0.4-6`, node kill/start = the local node processes |
| `lab.dryrun.toml` | The config for it: every PC in manual mode, so every step is a prompt |

```bash
# terminal 1
python3 scripts/lab/dryrun/fake_s3.py --lag-ms 300 --lag-prob 0.05 --double-prob 0.01
# terminal 2 (small numbers: a few minutes in all)
D="--config scripts/lab/dryrun/lab.dryrun.toml --results-dir /tmp/dryrun --yes"
python3 scripts/lab/dryrun/fake_operator.py -- scripts/lab/n2_stale.py $D --iterations 200 --repeats 1
python3 scripts/lab/dryrun/fake_operator.py -- scripts/lab/n1_race.py  $D --layout split --rounds 30 --repeats 1 --settle-s 1
python3 scripts/lab/dryrun/fake_operator.py -- scripts/lab/n3_outage.py $D --repeats 1 --warmup-s 5 --down-s 5 --tail-s 5
# Storage stopped and Rebuild also need dirtool and target/release/node with the directory code
# (p4/directory merged in). --start-nodes runs 3 nodes from config/nodes.toml (memory backend).
python3 scripts/lab/dryrun/fake_operator.py --start-nodes -- scripts/lab/rebuild.py $D --repeats 1 --clients 50
python3 scripts/lab/dryrun/fake_operator.py --start-nodes -- scripts/lab/storage_stopped.py $D --repeats 1 --clients 10 --outage-s 5
python3 scripts/lab/dryrun/fake_operator.py --start-nodes -- scripts/lab/max_clients.py $D --layout split --steps 50,100 --hold-s 22 --repeats 1
```
- Every run must end with `[fake operator] script exited with 0` and a `summary.md`.
- With `--results-dir` the dry runs stay out of `results/`.
- Expected in a dry run: Storage stopped's backup catch-up shows `n/a` / `False`, because the memory backend stores nothing in the fake S3. Its propagation gap is a few ms. Max clients shows CPU as `None` on Windows (no `/proc/stat`).
- Node and agent logs: `--log-dir` (default `<temp>/rescuemesh-dryrun`).
