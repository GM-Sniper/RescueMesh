# P4 storage investigation: SeaweedFS conditional writes and one PC down

Branch `p4/storage-investigation`, Nov 30 2026. No Rust code was changed. The evening update changes
the lab tooling: `scripts/lab-seaweedfs.sh` now pins the SeaweedFS version. Everything here
ran on one Windows 11 laptop (Docker Desktop 28.3, 16 CPUs) against a Docker copy of the lab layout.
The commands to rerun it in the lab on Wednesday are in [Rerun in the lab](#rerun-in-the-lab).

> **The upgrade to SeaweedFS 4.56 is NECESSARY, not optional.** 4.48 lets two writers both win
> a conditional write during a lock-ring change, i.e. when a PC dies or rejoins (bug #12857, fixed
> in 4.55). Our commit path, D-13 decision records and directory all rely on these writes.
> Before/after evidence in [Section 6](#6-race-test-across-failures-448-vs-456): on 4.48,
> 10 power cuts with 3-way races running gave **273 double-winner trials** (both writers told
> "you created it"); on 4.56, the same test gave **0**.
> `scripts/lab-seaweedfs.sh` now pins 4.56 and refuses any other version.

**Update (Nov 30, evening): what changed since the first version of this report.**
- **Version choice**: 4.56, the newest release (Section 1, "Which version to run").
- **Race across failures, 4.48 vs 4.56**: Section 6.
- **Mid-write power cut on 4.56, with a measured read and write stall**: Section 7.
- **Raw results**: one archive, `spike/seaweedfs/lab-topology/results/results.tar.gz`; how to unpack it is in Section 5.
- **Rerun commands**: Section 5. The pinned lab setup is in `scripts/lab-seaweedfs.sh`, `deploy/seaweedfs-docker/` and `docs/lab-bringup.md`.

**Update (Dec 1): step B, the ~18 s write hang, is in [Section 8](#8-step-b-the-write-hang-when-the-master-leaders-pc-dies-dec-1).** The hang is the Raft election (3–6 s) plus a fixed, untunable 15 s warm-up of the new leader. A leader PC crash costs 17.5–18.3 s; a leader PC network or power cut costs 24–27 s. Shorter election timeouts save at most 2.3 s but turn a 1–1.5 s stall of the leader PC into a 15 s outage. Recommendation: keep `-electionTimeout=3s`; decide the D-14 deadline (25 s vs about 35 s) on the cut case.

**Results of the first round, on 4.48** (commit `530be3e37`):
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

**This is the most important finding.** On 4.48, during a ring change (a filer dies, is cut off, or rejoins), two filers can both accept the same `If-None-Match: *` create. Our commit point (`requests/<id>`) and our claims (`claims/<resource>`) both rely on that check. The steady-state race test in Section 3 cannot see this bug. The failure passes in Section 4 were read tests, not concurrent-write tests. *(Evening update: Section 6 now runs exactly that race during ring changes, on 4.48 and 4.56.)*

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

### Which version to run: 4.56

The newest release is **4.56** (tagged Nov 30 2026, commit `604d39101`); 4.55 is from Nov 23. Both include #12857. I skimmed all 179 commits in `4.55..4.56` for regressions in the S3 gateway, the filer and the lock ring.

**No regressions found.** No commit is a revert, and none says it fixes something 4.55 broke. The closest matches (deadlocks, leaks, a hang) are in mount, master volume growth and test code, which we do not use.

**Changes in 4.56 that matter to us:**

| Commit | Change | Why it matters |
|---|---|---|
| `5b7e2d9e9` (#13083) | "retain released lock version watermarks": lock leases keep a stable acquisition id across a primary failover | The ring/lock path after a PC dies |
| `3d076dfcd` (#13116) | "aggregated metadata stream reads the log files of peers with their own store" | Exactly our layout: one local store per filer. Before this, a filer could miss a peer's persisted metadata log. **Guess:** related to the entries that went missing after the Nov 7 power cut |
| `2e81c0b7c` (#13064) | A rename whose source is missing locally is routed to the write owner | More owner routing; we do not rename |
| `0fb138722` (#13033) | `If-None-Match` compared weakly | Only ETag lists change. `*`, which we use, is unchanged |
| `207aa69a9` (#13102) | The filer's metadata log moves to its own collection by default (`metaLog.volumeGrowthCount` 2) | **Risk:** it uses a few more volumes. Our servers have `-max=50`, so this is fine; it is also why we wipe instead of upgrading in place |

**Flags**: every flag in `scripts/lab-seaweedfs.sh` exists in 4.56 (checked in `weed/command/*.go` at the tag). The Docker cluster started and ran every test below with the unchanged flags.

**Choice: 4.56 over 4.55**, for #13083 and #13116, which target exactly our failure cases. The cost is that 4.56 is one day old. The failure tests in Sections 6 and 7 are the evidence it holds up. If the lab finds a problem with 4.56, fall back to 4.55: change the four pinned values in `scripts/lab-seaweedfs.sh`.

**Pinned archive** (`linux_amd64.tar.gz`): MD5 `8ca21468313c7080dfd6f049f9fbba29` (matches the published `.md5`), SHA-256 `a8e88eddf8d3d11bcc1ed9da13f005a62f30d2c960d0f33e1ad1c34642223a77` (computed on Nov 30).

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
- The serial 200-trial run gives the same picture: harness overhead 0.9 ms p50, and p99 2.1 ms (create) and 8.8 ms (CAS); slowest PUT 1,010 ms p50.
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

**0. SeaweedFS 4.56 up on all 3 PCs**, exactly as in `docs/lab-bringup.md` steps 11–13. A PC still on 4.48 follows "Upgrading from 4.48" there first. Open TCP 8888 and 9333 to the client machine as well as 8333; the fix2 diagnosis reads filers and masters directly.

**1. Version.** On each PC run `./scripts/lab-seaweedfs.sh version`. It must print `weed 4.56 (604d39101): OK, pinned version`. Then check the running processes from the client machine:
`for ip in $IP1 $IP2 $IP3; do curl -s http://$ip:9333/dir/status | grep -o '"Version":"[^"]*"'; done`

**1b. Race across failures** (the before/after test of Section 6; about 6 minutes). Start both races on the client machine, in two terminals:
```bash
python3 race_test.py --gateways "$GW" --bucket p4failcreate --mode create --duration 330 --parallel 5 --progress 0 --sample 0 --out results/race-fail-lab-create.json
python3 race_test.py --gateways "$GW" --bucket p4failcas    --mode cas    --duration 330 --parallel 5 --progress 0 --sample 0 --out results/race-fail-lab-cas.json
```
- **Timeline**: after 20 s, pull one PC's plug. Plug it back in 20 s later and run `./scripts/lab-seaweedfs.sh start …` on it. Wait 40 s, then do the next PC. Do 5 cycles: PC1, PC2, PC3, PC1, PC2.
- **Record each event** on the client machine with `date +%s.%N`, just before pulling the plug and just before running `start`.
- **Write the times** into `results/race-fail-lab-events.json` in the format of `results/race-fail-4.48-events.json`: `{"cycle", "pc", "kill": [t, t], "start": [t, t]}`.
- **Analyse**: `python3 analyze_failure_race.py results/race-fail-lab`.

**Not comparable with Docker**: the "start" time is when SeaweedFS is started again, not when the PC is powered on, because a booting PC takes about a minute before it can run anything.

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

**5. Afterwards.** Plug the PC back in, run `./scripts/lab-seaweedfs.sh start <ip> <ips>` on it, then reset with `echo "s3.bucket.delete -name p4race" | ./weed shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888` and the same with `-name p4fix2` (not `curl -X DELETE`: 4.56 answers 409 for a non-empty bucket). **Never reuse these bucket names for the nodes' bucket.**

**Docker, on any laptop** (Windows Git Bash: put `MSYS_NO_PATHCONV=1` in front of every command). `SEAWEEDFS_VERSION` picks the image; the spike compose file defaults to 4.48 so the bug can be reproduced:
```bash
cd spike/seaweedfs/lab-topology
SEAWEEDFS_VERSION=4.56 docker compose up -d
docker compose run --rm tools python race_test.py --gateways http://pc1:8333,http://pc2:8333,http://pc3:8333 \
    --trials 1000 --mode both --parallel 10 --out results/race-docker-1000.json
docker compose down -v
# Each script below starts from a fresh cluster of the given version:
SEAWEEDFS_VERSION=4.48 bash run_race_failures.sh     # race across 5 power cuts (Section 6), ~7 min
SEAWEEDFS_VERSION=4.56 bash run_race_failures.sh
SEAWEEDFS_VERSION=4.56 DURING_WRITE_S=5 RATE=200 SETTLE=0 bash run_fix2_docker.sh kill pc1   # Section 7, with stall probe
bash run_fix2_docker.sh kill pc1          # power cut after the writes (Section 4, 4.48 by default)
bash run_fix2_docker.sh cut pc1           # network cut
```
`run_fix2_docker.sh` and `run_race_failures.sh` wipe and restart the cluster for every pass. New runs write their raw output into `spike/seaweedfs/lab-topology/results/`. `RUN_TAG=run2` keeps a second run's files apart.

**Raw results.** All raw output of the runs in this report, every anomaly included, is in one archive: `spike/seaweedfs/lab-topology/results/results.tar.gz` (52 files). Unpack it in that folder with `cd spike/seaweedfs/lab-topology/results && tar -xzf results.tar.gz`. The per-trial race logs inside it are gzipped (`race-fail-*-{create,cas}.json.gz`): run `gunzip -k` on them before `analyze_failure_race.py`. The `results/...` file names in Sections 3, 4, 6 and 7 are files inside this archive. The fix2 per-object manifests (`*-manifest.json`, ~1.4 MB each) were never committed; the per-gateway write counts and write-stall timings in Sections 4 and 7 come from them.

---

## 6. Race test across failures: 4.48 vs 4.56

**Setup.** `run_race_failures.sh` runs on a fresh cluster of the given version:
- **The races**: the 3-way create-if-absent race and the 3-way `If-Match` race run without pause, 5 trial groups each, one writer per gateway (`race_test.py --duration`).
- **The failures**: 20 s after the start, one PC is SIGKILLed (`docker kill`: master, volume, filer and gateway at once), left down 20 s, started again on its old data (`docker start`), and given 40 s. That is repeated 5 times, rotating pc1, pc2, pc3, pc1, pc2.
- **The clock**: kill and restart times are read inside the race container, so they are on the same clock as the trials. Each stamp brackets the `docker` command to within 0.7–2.4 s (one kill stamp: 6.1 s, 4.48 run 2, cycle 5).

`analyze_failure_race.py` puts each trial into exactly one window:

| Window | Trials in it |
|---|---|
| **kill** | The kill fell inside the trial, or the trial started up to 5 s after it |
| **outage** | Started while the PC was down, after the kill window |
| **rejoin** | The restart fell inside the trial, or the trial started up to 30 s after it |
| **steady** | Everything else |

Trials run much faster in the rejoin window because the restarting PC's writer fails at once (connection refused) and the other two do not hit the 1 s lock wait. That is why the rejoin counts are about 50× larger.

### Results

Two runs per version, 5 power cuts each, so 10 per version. Files: `results/race-fail-<version>[-run2]-{create,cas,events,windows}.json` and `.log`.

**Double-winner trials** (more than one writer got 2xx):

| Window | 4.48 create | 4.48 CAS | **4.56 create** | **4.56 CAS** |
|---|---|---|---|---|
| steady | 0 | 0 | **0** | **0** |
| kill | 0 | 0 | **0** | **0** |
| outage | 0 | 0 | **0** | **0** |
| **rejoin** | **194** (193 + 1) | **79** (79 + 0) | **0** | **0** |
| Trials in total (run 1 + run 2) | 42,378 | 30,991 | 42,325 | 32,217 |

**No-winner trials** (no writer got 2xx):

| Window | 4.48 create | 4.48 CAS | **4.56 create** | **4.56 CAS** |
|---|---|---|---|---|
| steady | 0 | 2 (all 412) | **0** | **0** |
| kill | 41 (all errors) | 0 | **36** (all errors) | **0** |
| outage | 0 | 0 | **1** (all errors) | **0** |
| **rejoin** | **2,402** (all errors; 2,387 of them HTTP 500 from both live gateways) | **237** (227 false 412 + errors) | **0** | **0** |

The trial counts per window and run are in the `-windows.json` files. CAS pre-writes that failed (no gateway accepted the unconditional pre-write) are not counted as trials. On 4.48: 10 in the kill windows and **5,421 in the rejoin windows**. On 4.56: 8 in the kill windows and 0 in the rejoin windows.

**Steady state on 4.56** (1,000 trials per mode, no failures, `results/race-docker-1000-4.56.json`):
- **Results**: 0 double winners, 0 no-winner trials, 0 read-back mismatches, the same as 4.48.
- **Winning PUT**: p50 3.3 ms create and 3.1 ms CAS; p99 40 ms and 13 ms.
- **Losing PUT**: p50 about 10 ms, p99 1,011–1,015 ms.
- **The ~1 s loser penalty is unchanged**: slowest writer per trial p50 1,006 ms, harness overhead under 1 ms.

### What the 4.48 double winners were

**Every double winner on 4.48 came 10–20 s after a PC was powered back on:**
- **Run 1**: all 193 create doubles and all 79 CAS doubles came in cycle 5, 10–15 s after pc2 restarted.
- **Run 2**: the single create double came in cycle 3, 15–20 s after pc3 restarted.

**What they looked like.** In every one of them:
- the restarting PC's gateway refused the connection (it was not up yet);
- the gateways of the two other PCs **both answered 200, in 2–14 ms (median 3.8 ms)**, to `If-None-Match: *` (or the same `If-Match` ETag) on the same key.

Neither waited for the other's lock, so two filers each decided on their own. That is #12857's description: two filers whose rings disagree each apply the conditional write under their own path lock.

**Worse: two versions of one object.** In **104 of the 273** double winners (60 create, 44 CAS, all in run 1), the two live gateways reported **different ETags for the same object** when it was read right after the trial (`etag_now_by_gateway` in `race-fail-4.48-windows.json`; one example: `race-cas/535aae58/022645`, pc1 vs pc3). The two filers kept two different versions of one object; nothing would have merged them. This read was taken right after each trial only, so whether they converged later was not measured.

**What this would do to RescueMesh:**
- **`requests/<id>`**: two nodes would both get `Committed` for one request with different plans, so the client could see two plans.
- **`claims/<resource>`**: one resource would be held by two incidents.
- **Directory and D-13 records**: the same holds for any create-if-absent record.

**On 4.56** there were none in 10 cycles. The 4.48 rejoin windows also had thousands of **HTTP 500** answers from both live gateways while a PC was restarting, and none on 4.56.

**How strong the evidence is.** The bug struck in 2 of 10 cycles on 4.48 and 0 of 10 on 4.56. By cycles alone that is not statistically significant: the trials inside one burst are not independent, and Fisher's exact test on 2/10 vs 0/10 gives p ≈ 0.47. The case for 4.56 is that plus:
- SeaweedFS's own description of the bug and its fix (#12857, Section 1);
- 4.56 having **zero** anomalies of any kind in its rejoin windows (no doubles, no 500s, no false 412s), across 72,588 trials;
- 4.48 having all three.

The lab rerun (Section 5, step 1b) adds more cycles on real machines.

### No-winner trials

- **kill window** (both versions): trials caught by the power cut itself. Every writer either timed out (10 s) or could not connect. This is expected: it is the moment the PC dies.
- **rejoin window, 4.48 only**:
  - create: 2,387 trials where both live gateways answered **HTTP 500** while the third PC was restarting (run 1: 1,092, all in cycle 3 with pc3 restarting; run 2: 1,295);
  - CAS: 227 trials where both live gateways answered **412 although the ETag was current** (false 412s), plus errors.

  None of this happens on 4.56.
- **Writes slow down during every outage**, on both versions. Only 0–29 trials per mode started in each outage window (about 16 s: from 5 s after the kill to the restart), compared with 5–6 per second per mode before the first kill. Section 7 shows why: after a power cut, writes hang for about 18 s.

**Conclusion.** **4.48 is not safe for our commit path when a PC fails.** Twice in 10 power cuts it let two writers both win the same create-if-absent or `If-Match` write, and in 104 of those trials it left two filers with different versions of one object. **4.56 showed no double winner, no false 412 and no 500 in the same test**, and the same steady-state behaviour as 4.48. The upgrade is necessary.

---

## 7. Power cut in the middle of the writes, with the stall measured

The same pass as in Section 4 (pc1 SIGKILLed 5 s into 2,000 writes at 200/s), with two changes:
- **A stall probe.** `fix2_repro.py probe` writes 50 probe objects first. Then, with one independent loop per gateway, it reads all 50 through that gateway every 0.25 s, plus one create-if-absent PUT per round, with a 2 s timeout. `fix2_repro.py stall` measures, per live gateway, the time from the kill to the first round after which every later round succeeded.
- **The writer gives up on the dead gateway** (`--skip-dead`): after a connection error that a fresh TCP connect confirms, the remaining writes for that gateway are skipped (status −2). Timeouts on live gateways never trigger this. Without it the write phase took 170 s and delayed the reads.

pc1 was the Raft master leader in both runs. Files: `results/fix2-kill-pc1-during-write-<version>-{manifest,read,diagnosis,probe,events,stall}.json`.

| | **4.48** | **4.56** |
|---|---|---|
| Writes acknowledged / failed (timeout) / skipped (pc1 gateway after it died) | 1,420 / 51 / 529 | 1,409 / 50 / 541 |
| Acknowledged writes unreadable afterwards (4 read rounds + diagnosis) | **0** | **0** |
| Writes that failed but landed (metadata on the live filers) | 16 (1,436 on the filers − 1,420 acknowledged) | 0 |
| **Read stall**: probe read rounds that failed on a live gateway after the kill | **8 rounds**, scattered **from 2.5 s to 102 s** after the kill (17 of 50 reads failed at 2.5 s; single reads at 31, 64 and 100 s) | **0 rounds**: no read failed, slowest read 1.0 s |
| **Write stall**: create-if-absent writes through a live gateway | **All writes hung for about 18 s** (see below) | **All writes hung for about 18 s** (same) |

**What the write stall looks like** (main writer, 5 s timeout, writes grouped by when they started):

| Time after the kill | 4.48 | 4.56 |
|---|---|---|
| 0–4 s | the first writes OK in under 10 ms, then 16 time out | the same |
| 4–14 s | every write times out (2 batches of 16) | the same |
| 14–18 s | 16 writes succeed, but take **4.8 s** each | 16 succeed, taking **3.6 s** each |
| after ~18–20 s | every write OK, p50 9 ms, max 46–58 ms | the same |

The probe's own writes (2 s timeout) agree: every probe write on both live gateways failed from 0.5 s to about 17 s after the kill, on both versions.

**Interpretation:**
- **Reads: 4.56 fixes the read stall.** 4.48 gives intermittent read failures for over a minute and a half after a power cut; 4.56 gives none.
- **Writes: 4.56 does not fix the write stall.** After the master leader's PC is power-cut, every write waits about 18 s on both versions.
- **Why the writes wait:** the master failover, confirmed in Section 8. That is the election (3–6 s at `-electionTimeout=3s`) plus a fixed 15 s warm-up of the new leader, which refuses assigns until every volume server has reported.
- **A non-leader PC:** killing it stalls writes for about 6 s, not 18 s (Section 8).
- **Data:** no acknowledged write was lost on either version. Writes that timed out may still have landed (16 did on 4.48), which our commit path handles: same `request_id`, then `AlreadyCommitted`.

---

## 8. Step B: the write hang when the master leader's PC dies (Dec 1)

**Question.** After a power cut of the PC that holds the Raft master leader, every write hangs for about 18 s (Section 7). How much of that is the master failover, how much is the filer and volume server, and should we shorten the failover by tuning the masters? The client side is already decided (D-14: P1 adds a 25 s overall deadline with backoff). So this section only decides whether to change the master flags as well. **The pinned flags are unchanged**; this is a report.

### Where the time goes

Source of 4.56 (`604d39101`) and the measurements below agree. A write after a leader failure waits for two things in a row:

1. **The Raft election: 1–2 × `-electionTimeout`.** The masters use `seaweedfs/raft` v1.2.4. A follower that hears nothing from the leader starts an election after a random time in `[electionTimeout, 2 × electionTimeout)` (`followerLoop`, `afterBetween(ElectionTimeout, 2·ElectionTimeout)`). With our pinned `-electionTimeout=3s`, that is 3–6 s; measured: 3.1–5.2 s.
2. **The new leader's warm-up: a fixed 15 s.** A master that has just become leader answers every assign with HTTP 503 `master is warming up, topology is still loading` for `pulse × WarmupPulseMultiplier` = 5 s × 3 = **15 s** (`weed/topology/topology.go`, `IsWarmingUp`). It waits that long so every volume server can report its volumes first. `pulse` is hard-coded to 5 (`NewTopology(..., 5, ...)` in `master_server.go`; the old `-pulseSeconds` flag is commented out in 4.56). **No flag changes these 15 s.**

So the hang is at least `election + 15 s`. Only the election part can be tuned.

### The master flags for election and heartbeat timing (4.56)

| Flag | Default | Lab (pinned) | What it does |
|---|---|---|---|
| `-electionTimeout` | `10s` | **`3s`** | A follower starts an election after `[1, 2) ×` this with no word from the leader. The leader also steps down if it cannot reach a quorum for this long (`checkQuorumActive`). A candidate's vote round also times out after `[1, 2) ×` this. |
| `-heartbeatInterval` | `300ms` | default | Leader → follower heartbeat, multiplied by a random `[1, 1.25)` per master. |
| `-raftHashicorp` | `false` | default | Switches to the hashicorp Raft library (its own `ElectionTimeout` / `HeartbeatTimeout` from the two flags above). Not tested: it changes the on-disk Raft state, so it means wiping all 3 PCs. |
| `-resumeState` | `true` | default | Only affects a single-master restart (it shortens the first election); no effect on failover in a 3-master cluster. |
| (none) | 15 s | 15 s | The leader warm-up above: `pulse` (5 s, hard-coded) × 3. |

Built-in safety in `seaweedfs/raft` v1.2.4: **PreVote** (Raft thesis §9.6). A follower that was briefly stalled first asks "would you vote for me?". The others say no while they still hear a live leader, so a stalled *follower* cannot depose a healthy leader (confirmed below).

### How it was measured

`spike/seaweedfs/lab-topology/failover/`: one Python process inside the Docker network (`failover.py`) both drives the load and triggers the failure through the Docker socket, so all timestamps come from one clock. Every run is on a **fresh cluster** built from `deploy/seaweedfs-docker` (pinned 4.56). The only change is `failover/pc.sh`, a copy of `deploy/seaweedfs-docker/pc.sh` that adds `MASTER_EXTRA` (extra master flags, last one wins) and hold files, so one process can be killed on its own.

During each run:
- **Writes:** a create-if-absent PUT of a fresh key through every gateway every 0.2 s (our commit path), 40 s client timeout.
- **Load:** plain PUTs at 200/s overall, the "mid-write" part.
- **Reads:** 5 objects per gateway every 0.5 s.
- **Master path alone:** `POST /dir/assign` on every master every 0.2 s, which checks the master path without the filer and gateway.
- **Leader:** `/cluster/status` on every master every 0.2 s.

"**Writes OK from**" is the time after the failure from which every write *issued* succeeds within 1 s. That is the outage a client sees.

Five failures, 3 runs each, to separate the master from the filer and volume server:

| Failure (pinned flags, `-electionTimeout=3s`) | New leader after | Assign OK from | **Writes OK from** (min / median / max) | Reads OK from |
|---|---|---|---|---|
| Leader PC power-cut (`docker kill`: all 4 processes SIGKILLed) | 3.1–4.0 s | 18.3–19.2 s | **17.5 / 17.6 / 18.3 s** | 0–2.8 s |
| Only the leader's **master** killed (volume, filer, gateway stay up) | 3.8–5.2 s | 18.8–20.2 s | **17.9 / 18.8 / 19.4 s** | 0 s |
| Only the leader PC's **volume, filer and gateway** killed (master stays) | no change | 0 s | **5.5 / 5.7 / 5.8 s** | 0 s |
| A **follower** PC power-cut | no change | 0 s | **5.7 / 6.0 / 6.1 s** | 0 s |
| Leader PC **network cut** (cable pulled: no TCP reset ever arrives) | 4.4–4.9 s | 23.9–27.3 s | **24.1 / 24.4 / 27.2 s** | 17.0–18.3 s |

What this shows:
- **The ~18 s is the master failover.** Killing only the leader's master gives the same hang as killing its whole PC. The filer and volume server alone cost about 6 s, which is the filer lock-ring change, so writes return 503 for those 6 s.
- **A network cut is worse than a crash: 24–27 s.** The election and warm-up are the same. But after the warm-up, the new leader answers assigns with HTTP 406 `failed to find writable volumes for collection: replication:001` for another 5–8 s (run 2: from 19.7 s to 27.3 s). No TCP reset ever arrives from the cut PC, so its volume server is presumably still counted as alive, and every `001` volume has a replica that cannot be written. The leader grows new volumes on the 2 live PCs before writes resume. **Reads** also stall for 17–18 s in this case (not after a crash). A real power cut gives no TCP reset either, so it presumably behaves like the network cut, not like `docker kill`.
- **Some single writes hang much longer than the outage.** When a PC dies, a few conditional writes that were routed to its filer hang 10–29 s and then return 503. This happens even when a follower dies. A per-call timeout plus a retry avoids it: the node's `request_timeout_ms = 2500` cuts these, and its retries succeed once "writes OK from" is reached.

### Two shorter election timeouts

Same leader-PC power cut, 3 runs each, plus one network cut each:

| Setting | New leader after | **Leader PC power-cut: writes OK from** (min / median / max) | Leader PC network cut (1 run) |
|---|---|---|---|
| Pinned: `-electionTimeout=3s` | 3.1–4.0 s | **17.5 / 17.6 / 18.3 s** | 24.1 / 24.4 / 27.2 s (3 runs) |
| `-electionTimeout=1500ms` | 1.6–2.2 s | **15.9 / 16.3 / 16.3 s** | 24.6 s |
| `-electionTimeout=1s -heartbeatInterval=200ms` | 1.0–1.4 s | **15.3 / 15.3 / 15.8 s** | 27.9 s |

As expected from the code: about **1.3 s saved at 1500 ms, about 2.3 s at 1 s**. The 15 s warm-up stays. The network-cut case does not improve, because its extra 5–8 s come after the warm-up.

### Side effects: false failovers when nothing died

The same three settings, each on a fresh cluster with the write load running:
- **Quiet:** 4 min with nothing happening.
- **Leader freeze:** the leader PC frozen with `docker pause` (all its processes stop, like a CPU stall or a long GC pause) for 0.5, 1, 1.5, 2, 3 and 4 s, 25 s apart.
- **Follower freeze:** the same on a follower.

| Setting | Quiet 4 min: failovers | Leader freeze: smallest that causes a failover | Follower freeze 0.5–4 s: failovers |
|---|---|---|---|
| Pinned `3s` | 0 | **3 s** (2 s: none) | 0 |
| `1500ms` | 0 | **1.5 s** (1 s: none) | 0 |
| `1s` + `200ms` heartbeat | 0 | **1 s** (0.5 s: none) | 0 |

- **Every false failover costs a full outage: writes hang 15–22 s afterwards** (warm-up included), even though nothing died. The 1500 ms case is a re-election of the *same* leader (new term, so it also gets the warm-up). In the master log, pc1 "becomes leader" again at the 1.5 s freeze.
- **A frozen follower never caused a failover** (PreVote works). Writes hang about as long as the freeze minus 1 s, through that follower's filer.
- **Not measured: network jitter and packet loss.** The plan was 3 min of `tc netem` delay 20 ms ± 20 ms with 1% loss, then 150 ms ± 100 ms with 5% loss, on all PCs. Docker Desktop's WSL2 kernel has no `netem` qdisc ("Specified qdisc kind is unknown"), so these soaks did not run. This needs a Linux host or the lab.

### Options for D-14 (to decide tomorrow)

The hang has a floor of `election + 15 s`, set by the leader warm-up, which no flag changes. The table compares the client deadline with what we measured.

| Option | Leader PC crash (SIGKILL) | Leader PC power or network cut | Leader stall that causes a false failover (with a 15–22 s outage) |
|---|---|---|---|
| **A. Keep `-electionTimeout=3s` (pinned), 25 s client deadline** | 17.5–18.3 s: inside 25 s | 24.1–27.2 s: **at or over 25 s** (1 of 3 runs over) | ≥ 3 s |
| B. `-electionTimeout=1500ms`, 25 s deadline | 15.9–16.3 s | 24.6 s (1 run): at the edge | ≥ 1.5 s |
| C. `-electionTimeout=1s -heartbeatInterval=200ms`, 25 s deadline | 15.3–15.8 s | 27.9 s (1 run): over | ≥ 1 s |
| D. Keep `3s`, client deadline about 35 s instead of 25 s | inside | inside, with about 8 s to spare | ≥ 3 s |

**Recommendation: keep `-electionTimeout=3s` (option A, or D if the network-cut case must be covered).**
- **Against shortening:** it saves at most 2.3 s on a real crash and nothing on a power or network cut. In exchange, a 1–1.5 s stall of the leader PC (GC, CPU spike, a busy laptop during the demo) becomes a 15+ s write outage although nothing died.
- **The deadline:** 25 s covers a crashed leader PC with about 7 s to spare. A leader PC that loses power or its network is at or just over 25 s; we measured it in Docker, not on the lab LAN. If D-14 must also cover a pulled cable or a power cut of the leader PC, the deadline should be about 35 s, not the election shorter.
- **Lab check on Wednesday:** pull the leader PC's network cable once and time the write outage; the rerun commands are in Section 5.

Results: `spike/seaweedfs/lab-topology/failover/results/` (summary in `results/summary.md`; raw streams gzipped). Rerun one case:
```bash
cd spike/seaweedfs/lab-topology/failover
MSYS_NO_PATHCONV=1 ./run_failover.sh base run pc-kill leader 1          # pinned flags
MASTER_EXTRA="-electionTimeout=1500ms" ./run_failover.sh et1500 run pc-cut leader 1
./run_failover.sh base soak freeze-leader --pause-ladder 0.5,1,1.5,2,3,4 --pause-target leader --duration 0
python summarize.py                                                       # the tables above
```

---

## 9. Next steps (P4)

1. **Upgrade the lab to 4.56 on Wednesday**, using the checklist in `docs/lab-bringup.md`, "Upgrading from 4.48". Then run Section 5 steps 1, 1b and 3 in the lab.
2. **The write stall after a power cut**: measured and explained in Section 8 (step B, Dec 1). The client side is decided (D-14: a 25 s overall deadline with backoff). Still to decide: whether 25 s is enough for a power or network cut of the leader PC (24–27 s in Docker), and whether to shorten the election (not recommended). See Section 8, "Options for D-14".
3. **The ~1 s loser penalty.** Decide whether the nodes' retry budget (`MAX_PLAN_ATTEMPTS = 3`, `request_timeout_ms = 2500`, client attempts of 2 s) should assume about 1 s per contended store write. This is unchanged in 4.56; see the 1,000-trial runs.
4. **Stale integration test.** `commit_race_exactly_one_committed_100_times` in `crates/node/src/s3_store.rs` fails on any SeaweedFS version: it commits empty plans, which have been queued (`Pending`) since `7fdb9b1` (Nov 20). The other 11 ignored S3 tests pass against 4.56. Fixed in the D-13 PR; not changed here, to avoid a conflict. `docs/lab-bringup.md` lists it as the known failure until that PR is merged.
