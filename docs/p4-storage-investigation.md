# P4 storage investigation: SeaweedFS conditional writes and one PC down

Branch `p4/storage-investigation`, Nov 30 2026. No production code was changed. Everything here
ran on one Windows 11 laptop (Docker Desktop 28.3, 16 CPUs) against a Docker copy of the lab layout.
The commands to rerun it in the lab on Wednesday are in [Rerun in the lab](#rerun-in-the-lab).

**Results in one paragraph.** We run SeaweedFS **4.48** (commit `530be3e37`).
- **Conditional PUTs are routed to one owner filer.** In 4.48, an S3 PUT with `If-None-Match: *` or a single `If-Match: <etag>` goes to one owner filer chosen by a lock ring that the master hands out. That filer checks the condition under its own per-path lock, against its own local metadata.
- **Steady-state races: no double winners.** 1,000 three-way races per mode, one writer per gateway, gave **0 double successes** for create-if-absent and **0** for compare-and-swap. The 95% upper bound is 0.3% per trial, by the rule of three.
- **Every contended race costs about 1 s.** One losing writer per trial waits about 1 s, which is SeaweedFS's lock-retry sleep, not our harness.
- **Known double-success bug in 4.48.** SeaweedFS's own 4.55 changelog says that while two filers disagree on the ring, both can accept the same conditional write. Ring changes happen when a filer dies or rejoins, so our create-if-absent is **not proven safe during a PC failure** on 4.48.
- **A dead PC loses nothing.** One PC hard-killed after the writes, cut off, or killed in the middle of 2,000 writes: 0 acknowledged objects were lost or stayed unreadable. Reads stalled for about 5–10 s right after the outage and were all back within about 30 s. 40 writes that timed out during the stall had in fact been stored. The "~30% unreadable" from Nov 1 did not reproduce.

---

## 1. Version, and how conditional writes are checked

### Exact version

| Where | Version |
|---|---|
| `scripts/lab-seaweedfs.sh` | **Not pinned.** It runs whatever `./weed` is (`WEED_BIN`). It does pass `-port.lance=0`, a flag that first exists in 4.43, so the script only works with 4.43 or later |
| `docs/lab-bringup.md` step 11, `docs/lab-setup.md` | Downloads `releases/download/4.48/linux_amd64.tar.gz` and checks `./weed version` says 4.48 |
| Docker / compose files | None in the repo before this branch. This branch adds `spike/seaweedfs/lab-topology/docker-compose.yml` pinned to `chrislusf/seaweedfs:4.48` |
| The image used here | `weed version` prints `30GB 4.48 530be3e37 linux amd64`, the same commit as the `4.48` git tag (Sep 28 2026) |

### Where the `If-None-Match` / `If-Match` check happens in 4.48

There are three places in the code. Paths are relative to the SeaweedFS source at tag `4.48`.

**(a) Early check at the gateway, against whichever filer the gateway is using.**

`PutObjectHandler` calls `checkConditionalHeaders` before anything else (`weed/s3api/s3api_object_handlers_put.go:105`). For a non-versioned bucket that resolves the entry with a plain `getEntry`, not the routed lookup:

```go
// weed/s3api/s3api_object_handlers.go, resolveObjectEntry
// For non-versioned buckets, verify directly
bucketDir := s3a.bucketDir(bucket)
return s3a.getEntry(bucketDir, object)
```

This check reads whatever filer the gateway is connected to, and that filer can lag behind the owner. It can only produce an extra 412: a stale "not found" makes `If-None-Match: *` pass on to (b), which decides for real. So it cannot create a double success, but it can cause a **false 412**. That happens for `If-Match` on an object that was just written, and for `If-None-Match: *` on a key that was just deleted, which is our claim-release path.

**(b) The actual decision: routed to the key's owner filer, under that filer's per-path lock.**

```go
// weed/s3api/s3api_object_handlers_put.go, putToFiler
// Route the create to the object's owner filer (its per-path lock serializes
// it); conditional/object-lock/non-reducible cases fall back to the lock.
if owner := s3a.routableWriteOwner(bucket, object); owner != "" {
    if cond, ok := routeWriteCondition(r, uniqueWritePath); ok {
        ...
        resp, err := s3a.routedPut(owner, s3a.objectRouteKey(bucket, object), lockKey, filePath, entry, cond, "", finalizeMutations)
```

`buildWriteCondition` (`weed/s3api/s3api_object_routed_write.go`) turns `If-None-Match: *` into `IF_NOT_EXISTS` and a single strong `If-Match` into `IF_ETAG_MATCH`. Both of our headers qualify. The owner filer then does this:

```go
// weed/server/filer_grpc_server.go, ObjectTransaction
pathLock := fs.entryLockTable.AcquireLock("ObjectTransaction", lockPath, util.ExclusiveLock)
defer fs.entryLockTable.ReleaseLock(lockPath, pathLock)
if conditionIsSet(req.Condition) {
    ...
    current, findErr := fs.filer.FindEntry(ctx, conditionPath)   // this filer's OWN local store
    ...
    if !writeConditionSatisfied(req.Condition, current) {
        return &filer_pb.ObjectTransactionResponse{ Error: "precondition failed",
            ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED }, nil
```

So the answer to the question is: **routed to one owner filer under a lock**, and the check reads **that owner's local metadata**.
- **How the owner is chosen**: by consistent hashing of the key over the lock ring (`LockRing.WriteOwner`, `weed/cluster/lock_manager/lock_ring.go`). The master pushes the ring to every filer and gateway. The gateway learns the masters and the filer group from its filer, so the lab's `-filer=`-only S3 command line still gets the ring (`weed/command/s3.go:307-309`).
- **What a non-owner does**: it forwards the transaction one hop to the owner (`forwardToWriteOwner`). If the owner is unreachable, the request **fails** rather than being applied somewhere else:
  ```go
  // weed/server/filer_grpc_server_route.go
  // An unreachable owner fails the request; it is never re-sent to another filer.
  // ... The ring hands the key on when the cooling-off window closes, so the outage is bounded.
  ```

**(c) Fallback: a cluster-wide distributed lock, then a check at the gateway.**

The fallback is used when there is no ring yet, the condition cannot be reduced, or the routed call returns an error that is not a failed precondition. It takes `withObjectWriteLock`, a short-lived lock on the ring member that owns the key. It then runs `checkConditionalHeaders` (the gateway's filer, as in a) and `CreateEntry` on the gateway's filer. When the lock is already held, the lock client sleeps exactly 1 s between attempts:

```go
// weed/cluster/lock_client.go, AttemptToLock
if strings.Contains(errorMessage, "lock already owned") { ... }
time.Sleep(time.Second)
return fmt.Errorf("%v", errorMessage)
```

That 1 s sleep is the ~1 s our race losers see (Section 3). **Guess, not confirmed:** I did not prove which step in a contended race reaches the lock path. The timings match it exactly: the slowest PUT has a p50 of 1004–1010 ms in every run.

### First release with owner-filer routing, and what changed up to 4.48

Found with a blobless clone of `github.com/seaweedfs/seaweedfs`, then `git log --diff-filter=A` on the routing files and `git tag --contains`:

| Release | Commit | Change |
|---|---|---|
| **4.29** (May 25 2026) | `f9bc6adf9` (#9629) | **First release that routes S3 conditional writes to one owner filer.** "A non-versioned, non-object-lock object write now goes straight to the key's owner filer as a single-mutation ObjectTransaction, which serializes it with the owner's per-path lock and evaluates the precondition, instead of taking a cluster-wide lock … PrimaryForKey returns "" until the ring view arrives, keeping writes on the lock until routing is known." Before 4.29, every conditional PUT used path (c) |
| 4.32 | `2d1b8be22` (#9806) | Object reads are routed to the owner filer too |
| 4.39 | `d35c4b3d2` (#10251) | Routed writes fail over to another filer when the owner is unreachable. That filer forwards to the owner, or fails |
| 4.46 | `8398af357` (#11109), `938a15eb9` (#11108) | Exclusive and conditional `CreateEntry` also routed to the owner. A moved key stays on its prior owner during a "cooling-off" window after a ring change |
| 4.48 (ours) | `f31a026b2` (#11453), `2f641a63d` (#11456) | "fix lock ring poisoning after leader change"; forwarded writes accepted only from ring members |

**Fixed after our version** (we do not have these):

| Release | Commit | Change |
|---|---|---|
| 4.53 | `76fddab5e` | "keep a re-registered filer in the lock ring when its old stream ends" |
| **4.55** (Nov 23 2026) | **`14631d530` (#12857)** | **"refuse a forwarded conditional write on a filer that is not its owner"**. From the commit message: *"While two filers' rings disagree (a cooling-off window closing at different times, or a filer that installed the ring without the prior snapshot), each could apply a conditional write of the same entry under its own path lock, and both callers saw success."* |
| 4.55 | `3aadc0fc4`, `c91da3d1f` | Bounded owner lookups at an unreachable owner; a filer fails its health check when it is absent from the ring |
| 4.56 | `0fb138722` | `If-None-Match` compared weakly, like the filer and volume servers |

**This is the most important finding.** On 4.48, during a ring change (a filer dies, is cut off, or rejoins), two filers can both accept the same `If-None-Match: *` create. Our commit point (`requests/<id>`) and our claims (`claims/<resource>`) both rely on that check. The steady-state race test in Section 3 cannot see this bug. The failure passes in Section 4 were read tests, not concurrent-write tests. **No test here has tried a race during a ring change.** That is the next test to run (see Next steps).

**Breaking config changes between 4.29 and 4.48** (1,328 commits). I compared every flag our lab script passes, at both tags, in `weed/command/*.go`:

| Flag (process) | 4.29 | 4.48 |
|---|---|---|
| `-peers`, `-defaultReplication`, `-volumeSizeLimitMB`, `-electionTimeout` (master) | yes | yes |
| `-max` (volume) | yes | yes |
| `-filerGroup`, `-defaultStoreDir`, `-localSocket` (filer) | yes | yes |
| `-ip.bind`, `-port.iceberg`, `-localSocket` (s3) | yes | yes |
| **`-port.lance` (s3)** | **no** | yes (added in 4.43, `8c7d714d5`) |

- **The only incompatibility for us**: `-port.lance=0` does not exist before 4.43. On 4.29–4.42 our lab script's S3 gateway would exit with an unknown-flag error. Going up instead (4.48 → 4.55/4.56) keeps every flag we use.
- **What I looked for**: commit messages in `4.29..4.48` mentioning breaking changes, removed or renamed options, changed defaults, deprecations or migrations.
- **What I found**: no other breaking change to the master, volume, filer or s3 options we use. The Lance/Iceberg work is opt-in, and we turn its ports off.
- **Not checked**: whether the on-disk formats are compatible across versions. **Guess:** a mixed-version cluster is not safe; upgrade all 3 PCs together and wipe.

---

## 2. Local copy of the lab layout

`spike/seaweedfs/lab-topology/`:
- `docker-compose.yml`: 3 containers `pc1`–`pc3`, image `chrislusf/seaweedfs:4.48`.
- `pc.sh`: runs inside each container. It starts master, volume, filer and S3 with **the same flags as `scripts/lab-seaweedfs.sh`**, each under a restart loop. The flags:
  - master: `-peers=pc1:9333,pc2:9333,pc3:9333 -defaultReplication=001 -volumeSizeLimitMB=256 -electionTimeout=3s`
  - volume: `-max=50`
  - filer: `-filerGroup=rescuemesh -defaultStoreDir=/data/filer` (its own local store on each PC)
  - s3: `-filer=<own>,<other two>` (own filer first) `-port.iceberg=0 -port.lance=0`

That gives 3 masters, 3 volume servers, 3 filers and 3 gateways. One container is one PC, so `docker kill` SIGKILLs all four processes in the same instant, which is the plug being pulled.

**Verified after start-up:**
- One Raft leader with two peers (`/cluster/status`).
- Three volume servers registered (`/vol/status`).
- Every volume placed on exactly 2 different PCs, for example `'1': ['pc1:8080','pc2:8080']`.
- Metadata for every object on all 3 filers within 10 s.

**Differences from the lab:**
- Everything runs on one machine, so the network is a Docker bridge with sub-millisecond latency, not a LAN.
- There are no real disks or power supplies.

Our object sizes (159–163 B JSON) are stored as one chunk on a volume server, with only metadata in the filer (`"Content": null`, one `file_id`).

---

## 3. Race test: one winner?

`spike/seaweedfs/lab-topology/race_test.py` uses only the Python standard library and is not in the Cargo build.

**How a trial works:**
- Each trial has 3 writer threads, one per gateway, each with a keep-alive connection opened **before** the trial.
- All 3 are released from one barrier and PUT the same key: `If-None-Match: *` on a fresh key (create), or `If-Match: <ETag>` on a key just written with a body unique to that key (CAS).
- After each trial the key is read back and must hold the winner's body.
- `--parallel 10` runs 10 independent trial groups at once, each on its own keys. It was needed because a contended trial takes ~1 s.

**What is recorded:**
- Every trial with no winner or more than one is written out in full. For each writer: its status, its class (`real_412` / `timeout` / `5xx` / `client_error`), the error body, its latency, the ETag it sent, and the object's ETag afterwards as seen through all 3 gateways.
- A time breakdown for every trial, split into: CAS pre-write, connection set-up, start lag after the barrier, the PUT, waiting for the slowest writer, read-back, and harness overhead.

### Results (Docker, 4.48)

| Run | Trials | Double successes | No winner | Read-back mismatch | Statuses |
|---|---|---|---|---|---|
| create, 10 parallel groups | 1,000 | **0** | 0 | 0 | 1,000 × 200, 2,000 × 412 |
| CAS, 10 parallel groups | 1,000 | **0** | 0 | 0 | 1,000 × 200, 2,000 × 412 |
| create, serial (breakdown run) | 200 | 0 | 0 | 0 | 200 × 200, 400 × 412 |
| CAS, serial (breakdown run, see note) | 200 | 0 | **2** | 0 | 198 × 200, 402 × 412 |

**0 doubles in 1,000 trials** means the 95% upper bound on the double-success rate is **3/1000 = 0.3% per trial** (rule of three). That holds for each mode separately, for this steady state only. It says nothing about the ring-change window in Section 1.

**Per-write latency** (all writes of the 1,000-trial runs; 3,000 per mode):

| | create p50 | create p99 | CAS p50 | CAS p99 |
|---|---|---|---|---|
| Winning PUT (200) | 2.5 ms | 7.2 ms | 2.6 ms | 24.9 ms |
| Losing PUT (412) | 5.7 ms | 1,008 ms | 7.7 ms | 1,010 ms |
| All PUTs | 3.9 ms | 1,008 ms | 3.9 ms | 1,009 ms |
| CAS pre-write (unconditional PUT) | – | – | 2.4 ms | 36.0 ms |
| Start spread between the 3 writers | 0.36 ms | 2.6 ms | 0.33 ms | 3.8 ms |

### Is the ~1 s the store or the harness? The store.

Time breakdown per trial, 1,000-trial runs (create / CAS):

| Part of a trial | p50 | p99 |
|---|---|---|
| Connection set-up during the run | 0 / 0 (30 connects in total = 10 groups × 3, all before the first trial) | 0 / 0 |
| Start lag after the barrier | 0.34 / 0.31 ms | 3.8 / 3.1 ms |
| **Slowest writer's PUT** | **1,005 / 1,005 ms** | 1,010 / 1,011 ms |
| Waiting for the slowest writer, beyond its PUT | 0.8 / 0.7 ms | 6.2 / 5.2 ms |
| Read-back GET | 1.3 / 1.4 ms | 6.8 / 6.8 ms |
| Harness overhead (total − setup − slowest PUT − read-back) | 0.8 / 0.7 ms | 6.2 / 5.2 ms |
| Whole trial | 1,007 / 1,010 ms | 1,014 / 1,022 ms |

- 877 of the 1,000 create trials and 881 of the 1,000 CAS trials took over 500 ms, and **every one of them is explained by a single PUT that took over 500 ms**.
- The serial 200-trial run gives the same picture: harness overhead 0.9 ms p50 and 2 ms p99; slowest PUT 1,010 ms p50.
- Uncontended PUTs measured one at a time take 1–3 ms (200) and about 0.8 ms (412).

So the second is spent inside SeaweedFS: one loser per contended trial waits out the lock client's `time.Sleep(time.Second)`. **What this means for us:**
- `ResourceTaken` and `AlreadyCommitted` answers from the store usually cost about 1 s, not milliseconds.
- `request_timeout_ms = 2500` covers one such wait but not three.
- This matches the comment in `config/nodes.toml`: "racing writers can wait ~1 s on the gateway's lock".

### The CAS trials with no winner

Both serial-run cases (trials 47 and 111) look the same:
- All 3 writers got a **real 412** (`PreconditionFailed` XML body) in 1.4–3.0 ms. There were no timeouts, 5xx or client errors.
- Each writer sent ETag `"cc51b8…"`, and afterwards all 3 gateways reported exactly that ETag for the object.

So the condition was true and all three still got 412: **false 412s, which hurt availability but not safety.** The most likely cause is check (a) in Section 1: each gateway's early check read a filer that had not yet received the pre-write. **This is a guess**; I did not capture which filer each gateway read.

In that serial run every CAS key had the same pre-write body ("initial"), so all ETags were identical. I then changed the pre-write to a unique body per key so that a stale ETag can never match by chance. The 1,000-trial CAS run used unique bodies and had **0** no-winner trials; an earlier 200-trial smoke run with identical bodies had 3. I cannot tell from these numbers whether unique bodies or parallel groups made the difference.

**Effect on our code:** `S3Store::claim` treats a 412 on its `If-Match` swap as "lost, look again" and retries up to 4 rounds, so a false 412 costs a retry, not correctness.

---

## 4. Fix 2 repro: one PC down

`spike/seaweedfs/lab-topology/fix2_repro.py` has three steps:
- **write**: 2,000 JSON objects of about 160 B, round-robin over the 3 gateways, each with `If-None-Match: *` like the nodes. It then records, per object, which filers hold its metadata, its `file_id`, and which volume servers hold that volume (from the master's `/dir/lookup`).
- **read**: every acknowledged object through every live gateway, in 4 rounds 20 s apart, with a 5 s timeout. A read only counts if the body's MD5 matches what was written.
- **diagnose**: for each object still unreadable in the last round:
  - is its metadata on each live filer?
  - is its data still on a live volume server? This is checked with a direct GET of the `file_id` on each replica.

`run_fix2_docker.sh` runs the whole pass on a fresh cluster. The target was **pc1, the Raft master leader** at the time, so the worst case.

| Pass | How pc1 went down | Acked objects | Unreadable in the first round (started ~1 s after the outage) | Through every live gateway | 2nd round (~30 s) | Last round (~80 s) |
|---|---|---|---|---|---|---|
| kill | `docker kill --signal KILL` on the pc1 container: master, volume, filer and s3 killed together; `Exited (137)` | 2,000 | 12 (pc2 gateway: 12, pc3: 0) | 0 | 0 | **0** |
| network cut | `docker network disconnect -f` (pc1 keeps running, isolated) | 2,000 | 16 (pc2: 10, pc3: 6) | 0 | 0 | **0** |
| kill in the middle of the writes | SIGKILL 5 s into 2,000 writes at 200/s | 1,447 of 2,000 | 0 (read ~26 min after the kill, see below) | 0 | 0 | **0** |

**Diagnosis.**
- **Kill and cut passes**: no object was unreadable in the last round, so there was nothing to classify (`unreadable_objects: 0`). Every failed read in the first round was a 5 s client **timeout** (status −1), never a 404 or 5xx.
- **Which objects timed out**: the first 12–16 objects requested, one per reader thread. Their volumes did not matter: the kill pass's `obj-00003` sits on volume 5 (pc2+pc3), with no copy on pc1. So the cause is a **gateway stall right after the outage**, not missing data or metadata.
- **What the survivors' logs show**: `reader_at.go:270 fetching chunk … context canceled`. The gateways were waiting on pc1's volume server or filer, which no longer answered, until our 5 s timeout cancelled the read.
- **When it cleared**: after the first stall each gateway skips the unreachable owner (`unreachableOwnerTTL = 2 * time.Second`, `weed/s3api/s3api_object_routed_read.go`), and reads came back.
- **Before the outage**: all 3 filers held metadata for all 2,000 objects, so nothing was missing to begin with.

**Mid-write kill, what happened to each of the 2,000 writes** (`results/fix2-kill-pc1-during-write*`):

| Gateway | Acknowledged (200) | Failed (5 s timeout) | Failed but landed (metadata on the live filers) |
|---|---|---|---|
| pc1 (killed at 5 s) | 154 | 513 | 0 |
| pc2 | 647 | 20 | **20** |
| pc3 | 646 | 20 | **20** |

- **Acknowledged writes**: all 1,447 are readable through both live gateways, with the right bytes. All 1,447 have metadata on both live filers, and none is missing. **The power cut lost no acknowledged write.**
- **Writes through a live gateway that failed** (20 each on pc2 and pc3) are the stall right after the kill, and every one of them was in fact stored: metadata for 1,487 objects is on both live filers, 1,447 acknowledged + 40 not. That is the "write may have landed" case our commit path already handles: it keeps the claims and the client retries with the same `request_id`, which comes back `AlreadyCommitted`.
- **Volumes after the kill**: volumes 1–6 (created before the kill) have one live copy each, on pc2 or pc3. SeaweedFS created volumes 7–12 on pc2+pc3 for the writes after the kill, so those have 2 live copies.
- **Run defect**: the read and diagnose steps of this pass ran about 26 minutes after the kill, not 1 s after, because the driver script hung. Its bare `wait` also waited for the `tee` that logs the run. The script is fixed (`wait "$KILLER"`), and the reads were run by hand on the still-killed cluster; the run log shows it. So this pass answers "was anything lost?" (no), but **not** "how long did reads stall?". The kill and cut passes answer that question.

**Compared with the earlier claim.** `docs/lab-bringup.md` says about 30% of saved objects cannot be read from the other two PCs while one PC's SeaweedFS is stopped (P5's test, Nov 1). **That did not reproduce** on 4.48 with this layout:
- **Kill and cut passes**: 0% stayed unreadable, with metadata settled for 10 s before the outage.
- **Mid-write kill**: 0% of acknowledged writes were unreadable or lost.

Possible reasons, all **guesses**: the Nov 1 test used a different version or layout, or read through the stopped PC's own gateway, or stopped the PC for longer than our 80 s. Rerun it in the lab with the commands below before quoting either number in the report.

**What this means for us:**
- **A power cut needs no special read path.** A reader sees a timeout for a few seconds, then everything is back. Our nodes' `request_timeout_ms = 2500` turns the stall into `StateUnavailable` and a client retry.
- **Gateway on the dead PC.** A node whose own gateway is on the dead PC cannot reach the store at all. That is fine, since its node is dead too.

---

## 5. Rerun in the lab

The scripts need only `python3` (3.8+) on the PC that runs them, which is the client machine. Run each from the repo root after `git switch p4/storage-investigation`.

Set the IPs first:
```bash
IP1=...; IP2=...; IP3=...
GW="http://$IP1:8333,http://$IP2:8333,http://$IP3:8333"
FI="http://$IP1:8888,http://$IP2:8888,http://$IP3:8888"
MA="http://$IP1:9333,http://$IP2:9333,http://$IP3:9333"
cd spike/seaweedfs/lab-topology
```

**0. SeaweedFS up on all 3 PCs**, exactly as in `docs/lab-bringup.md` steps 11–13 (4.48, `scripts/lab-seaweedfs.sh start`). Open TCP 8888 and 9333 to the client machine as well as 8333; the fix2 diagnosis reads filers and masters directly.

**1. Version.** On each PC run `./weed version`. It must print `4.48 530be3e37`.

**2. Race test** (about 4 minutes per run on Docker; the LAN adds about 1 ms per call):
```bash
python3 race_test.py --gateways "$GW" --trials 1000 --mode both --parallel 10 --out results/race-lab-1000.json
python3 race_test.py --gateways "$GW" --trials 200 --mode both --parallel 1 --out results/race-lab-breakdown-200-serial.json
```
- Look at `double_success_trials` (must be 0) and `no_success_trials`.
- Anything printed as `ANOMALY` has every writer's status, class, body and ETags.
- `time_breakdown` shows whether the slow part is the PUT.

**3. Fix 2, power cut.** Pick the PC to kill. If you can, make it the Raft leader: `curl -s http://$IP1:9333/cluster/status`.
```bash
python3 fix2_repro.py write --gateways "$GW" --filers "$FI" --masters "$MA" --count 2000 --out results/fix2-lab-kill-manifest.json
# Pull the power plug of that PC now (really unplug it: nothing may shut down cleanly).
# Then, with LIVE = the other two PCs, e.g. PC1 was pulled:
python3 fix2_repro.py read --gateways "http://$IP2:8333,http://$IP3:8333" --manifest results/fix2-lab-kill-manifest.json \
    --rounds 4 --interval 20 --out results/fix2-lab-kill-read.json
python3 fix2_repro.py diagnose --filers "http://$IP2:8888,http://$IP3:8888" --masters "http://$IP2:9333,http://$IP3:9333" \
    --live-hosts "$IP2,$IP3" --manifest results/fix2-lab-kill-manifest.json --read results/fix2-lab-kill-read.json \
    --out results/fix2-lab-kill-diagnosis.json
```

If the plug cannot be pulled, the nearest software version is a SIGKILL of everything on that PC in one command. Kill the supervisors in the same command, or they restart weed:
```bash
pkill -KILL -f 'rescuemesh-weed-supervisor|weed .*rescuemesh-seaweed'
```
This is still not one instant, unlike `docker kill`. **Never use `lab-seaweedfs.sh stop`** for this test: it stops processes cleanly.

**Mid-write variant**: start `write` with `--rate 200 --settle 0`, and pull the plug about 5 s after it starts.

**4. Fix 2, network cut.** Same three commands with `fix2-lab-cut-*` file names. Instead of the plug, unplug that PC's network cable. If that is not possible, use `sudo ip link set <interface> down` on that PC; that needs sudo.

**5. Afterwards.** Plug the PC back in, run `./scripts/lab-seaweedfs.sh start <ip> <ips>` on it, then reset with `curl -X DELETE http://127.0.0.1:8333/p4race` and `curl -X DELETE http://127.0.0.1:8333/p4fix2`. **Never reuse these bucket names for the nodes' bucket.**

**Docker, on any laptop** (Windows Git Bash: put `MSYS_NO_PATHCONV=1` in front of every command):
```bash
cd spike/seaweedfs/lab-topology
docker compose up -d
docker compose run --rm tools python race_test.py --gateways http://pc1:8333,http://pc2:8333,http://pc3:8333 \
    --trials 1000 --mode both --parallel 10 --out results/race-docker-1000.json
bash run_fix2_docker.sh kill pc1          # power cut (docker kill = SIGKILL, never docker stop)
bash run_fix2_docker.sh cut pc1           # network cut
DURING_WRITE_S=5 RATE=200 SETTLE=0 bash run_fix2_docker.sh kill pc1   # power cut in the middle of the writes
docker compose down -v
```
`run_fix2_docker.sh` wipes and restarts the cluster for every pass. All raw output, every anomaly included, is in `spike/seaweedfs/lab-topology/results/`.

---

## 6. Next steps (P4)

1. **Race across a ring change.** This is the 4.55 bug. Run `race_test.py --mode create` with all 3 gateways, and kill one PC (or cut it, then reconnect it) in the middle of the run. Count doubles among the writers on the two live gateways. **Not run yet.**
2. **Decide on the version.** Either upgrade the lab to 4.55 or later, which has #12857 and keeps all our flags, or keep 4.48 and accept the ring-change window.
3. **The ~1 s loser penalty.** Decide whether the nodes' retry budget (`MAX_PLAN_ATTEMPTS = 3`, `request_timeout_ms = 2500`, client attempts of 2 s) should assume about 1 s per contended store write.
