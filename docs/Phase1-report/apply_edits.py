"""Applies the report edits to the exported Google Doc (.docx) and writes a new .docx.

usage: python apply_edits.py IN.docx OUT.docx
Every edit asserts that the text it replaces is still there, so a doc that changed since
the export fails loudly instead of being edited in the wrong place.
"""
import copy, os, sys
import docx
from docx.shared import Inches
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_COLOR_INDEX

HERE = os.path.dirname(os.path.abspath(__file__))
FIG = os.path.join(HERE, "figures")
d = docx.Document(sys.argv[1])
done = []
touched = []   # runs changed or added here: highlighted green at the end so the team can review them

def para(start):
    hits = [p for p in d.paragraphs if p.text.strip().startswith(start)]
    assert len(hits) == 1, f"{len(hits)} paragraphs start with {start!r}"
    return hits[0]

def replace(p, old, new):
    """Replace text inside one run if possible (keeps formatting); else rebuild the runs."""
    assert old in p.text, f"not found: {old[:60]!r}"
    for r in p.runs:
        if old in r.text:
            r.text = r.text.replace(old, new)
            touched.append(r); done.append(old[:50]); return
    full = p.text.replace(old, new)          # spans runs: keep the first run's formatting
    p.runs[0].text = full
    for r in p.runs[1:]:
        r._r.getparent().remove(r._r)
    touched.append(p.runs[0]); done.append(old[:50] + " (runs merged)")

def set_after_label(p, text):
    """Paragraphs like 'E2, increasing load. ...': keep the bold label run, replace the rest."""
    runs = p.runs
    runs[1].text = text
    for r in runs[2:]:
        r._r.getparent().remove(r._r)
    touched.append(runs[1]); done.append(p.text[:40])

def add_para_after(p, text):
    new = copy.deepcopy(p._p)
    p._p.addnext(new)
    np = docx.text.paragraph.Paragraph(new, p._parent)
    np.runs[0].text = text
    np.runs[0].bold = None
    for r in np.runs[1:]:
        r._r.getparent().remove(r._r)
    touched.append(np.runs[0])
    return np

def picture_before(p, name, width=6.3):
    ip = p.insert_paragraph_before()
    ip.alignment = WD_ALIGN_PARAGRAPH.CENTER
    ip.add_run().add_picture(os.path.join(FIG, name), width=Inches(width))
    done.append("figure " + name)
    return ip

def set_cell(cell, text):
    p = cell.paragraphs[0]
    if p.runs:
        p.runs[0].text = text
        p.runs[0].bold = None   # data cells are plain; only header rows are bold, and they are never set
        touched.append(p.runs[0])
        for r in p.runs[1:]:
            r._r.getparent().remove(r._r)
    else:
        touched.append(p.add_run(text))
    for extra in cell.paragraphs[1:]:
        extra._p.getparent().remove(extra._p)

def add_row(table, values, like=-1):
    tr = copy.deepcopy(table.rows[like]._tr)
    table._tbl.append(tr)
    row = table.rows[-1]
    for c, v in zip(row.cells, values):
        set_cell(c, v)

def table(first_header):
    hits = [t for t in d.tables if t.rows[0].cells[0].text.strip() == first_header]
    return hits

# ---------------- Abstract ----------------
replace(para("A service that coordinates campus emergencies"),
        "the highest load tested did not reach saturation, ",
        "in client ramps of up to 96 clients throughput saturated at about 165 requests per second once 95% of plans claimed a resource, ")

# ---------------- Section 3: Table 3c and E3 ----------------
t3c = [t for t in d.tables if t.rows[0].cells[0].text.strip() == "Run" and len(t.columns) == 7][0]
e3row = [r for r in t3c.rows if r.cells[0].text.startswith("Load imbalance")][0]
for c, v in zip(e3row.cells, ["Load imbalance (E3), node 2 loaded, single machine", "19,289", "38.0%", "24.0%", "38.0%", "0.962", "e3-loaded-r1 to r3"]):
    set_cell(c, v)
add_row(t3c, ["Uniform comparison for E3, single machine", "19,926", "33.3%", "33.1%", "33.6%", "0.9998", "e3-uniform-r1 to r3"])
add_row(t3c, ["Failure-free ramp, 100 resources", "51,310", "31.84%", "34.59%", "33.56%", "0.999", "ramp-100"])
add_row(t3c, ["Failure-free ramp, 50 resources", "94,654", "27.85%", "38.03%", "34.11%", "0.984", "ramp-50"])
done.append("Table 3c rows")

p92 = para("In lab-500k, the final run on the three laboratory machines")
replace(p92, "and a controlled comparison belongs to E3.", "and the controlled comparison follows.")
e3p = add_para_after(p92,
    "Under uniform load without failures the shares were close to even: in the two failure-free ramps each node won "
    "27.85 to 38.03% of the requests (Jain's index 0.999 with 100 resources and 0.984 with 50), and the index was at least "
    "0.958 in every stage of both ramps. We measured load imbalance (E3) on a single machine running three node processes and "
    "three client processes with the laboratory code and configuration, since the planner-cost setting is per node and the test "
    "depends only on the election rule. In three repeated runs with node 2 given about 10 ms of extra planning per request, its "
    "share of wins fell to 24.0% (23.9 to 24.1%, 19,289 requests), and nodes 1 and 3 absorbed the difference equally (38.0% each), "
    "whereas in three uniform runs every node won 32.7 to 34.1% (Jain's index 0.9997 to 0.9999). The effect was strongest at the "
    "lightest load (22.2% with 3 clients) and narrowed as the machine saturated (25.7% with 12): the machine ran near full CPU "
    "throughout and all three nodes shared one CPU reading, leaving only the queue and the service time to set node 2 apart, so the "
    "test is conservative. The median latency did not change (64.2 against 64.3 ms) and the p95 rose from 193 to 212 ms, because "
    "the requests that node 2 still won took its slower path. Thus, the election moves work away from a loaded node without any "
    "request being lost, as Figure 12 shows.")
nxt = e3p._p.getnext()
cap = add_para_after(e3p, "Figure 12. Node 2's share of elections won at each load level, uniform against node 2 loaded, three repeats each (single machine, e3-uniform-r1 to r3 and e3-loaded-r1 to r3).")
picture_before(cap, "fig12-load-imbalance.png")
done.append("E3 paragraph + Figure 12")

# ---------------- Section 4 ----------------
replace(para("The planner is deterministic"),
        " The laboratory run used the default small setting of 10 incidents, 20 resources and 1 iteration on all three nodes, and the measured plan time was 0.05 ms at p50 and 0.11 ms at p95 over 514,870 planning attempts, including the hand-off to the blocking pool (lab-500k).",
        "")
replace(para("Within each node, shared data uses the lightest mechanism"),
        "Our behaviour when arrivals exceed capacity is not yet observed, as the highest load tested was 24 clients at 105 requests per second (lab-500k), where throughput matched the offered load.",
        "When arrivals exceeded capacity, throughput stayed flat while latency grew: with 100 resources, throughput stayed between 161 and 168 requests per second from 6 to 96 clients, while the median latency rose from 13.8 to 30.8 ms, the p95 from 27 ms to 2.1 s and the mean queue from about 1 to 6 per node, and 198 of 51,310 requests (0.39%) were lost after three attempts (ramp-100).")

# ---------------- Section 5 ----------------
t4 = [t for t in d.tables if t.rows[0].cells[0].text.strip() == "Case" and len(t.columns) == 4][0]
lab4 = {
    "Elected node fails with a request in flight": "19 new rounds after the remembered winner was muted; 1,302 caught requests answered at a median of 2.04 s, none lost (lab-500k)",
    "Winner fails after saving": "80 replies marked duplicate and 240 commits refused as already committed, each returning the stored plan (lab-500k)",
    "Non-elected node fails": "New requests before detection took a median of 317 ms; 1,303 of 174,421 requests sent during mutes needed one retry, mostly after resource conflicts; none lost (lab-500k)",
    "Node fails during an election": "2.46% of election records waited the full 300 ms bid timeout, none in the failure-free ramps; every election chose a winner (lab-500k)",
    "Node fails during the commit": "Not isolated in the laboratory; covered by the automated tests",
    "Slow node falsely suspected": "Not observed: no false suspicion during client load (lab-500k)",
    "Slow request beyond the deadline": "3 retried requests overlapped no mute, and all were answered (lab-500k)",
    "Two nodes silent, one live": "Not run; design reasoning, since the injector never silences two nodes",
    "Muted node returns with old work": "No win or commit between a mute's end and the node's ready event (lab-500k)",
    "Duplicate request after a retry": "80 duplicates, each carrying the stored plan (lab-500k)",
}
for row in t4.rows[1:]:
    key = row.cells[0].text.strip()
    set_cell(row.cells[3], lab4[key])
    if key == "Slow node falsely suspected":
        set_cell(row.cells[2], "Commit race test, run 100 rounds; the full-system case is design reasoning")
    if key == "Two nodes silent, one live":
        set_cell(row.cells[2], "Automated test at node level; the full-system case is design reasoning")
    if key == "Non-elected node fails":
        set_cell(row.cells[1], "The others wait at most T until it is suspected; most requests need no retry, but the burst released after the wait can exhaust the 3 plan attempts on one popular resource")
done.append("Table 4")

replace(para("If the node fails again during catch-up"),
        "The expected recovery time is roughly one heartbeat interval plus one store read, which is about 500 ms plus the read.",
        "The expected recovery time is at most one heartbeat interval plus one store read, and usually less, because either peer's heartbeat suffices; in lab-500k it took a median of 0.17 s and at most 0.29 s.")

f5 = para("[Insert Figure 5 here]")
picture_before(f5, "fig5-failure-timeline.png")
f5._p.getparent().remove(f5._p)
replace(para("Figure 5. Failure and recovery timeline"), "Figure 5. Failure and recovery timeline, separating detection, failover, rejoin and readiness.",
        "Figure 5. Failure and recovery timeline from one 12.2 s mute of node 1 in lab-500k, separating detection, failover, rejoin and readiness.")

t5 = [t for t in d.tables if t.rows[0].cells[0].text.strip() == "Load (clients)"][0]
for row in list(t5.rows):
    if row.cells[0].text.strip().startswith("[placeholder"):
        row._tr.getparent().remove(row._tr)
done.append("Table 5 empty rows")

p142 = para("Thus, at this load, failover time follows")
cap9 = add_para_after(p142, "Figure 9. Detection, failover and recovery for each of the 147 mutes in lab-500k.")
picture_before(cap9, "fig9-detection-failover-recovery.png")

# ---------------- Section 6 ----------------
replace(para("The store nonetheless remains one logical dependency"),
        "though nothing is lost [placeholder: run_id or repeated result],",
        "though nothing is lost, as we observed during laboratory bring-up on November 1,")

t6b = table("Test")[0]
lab6b = ["No request_id committed twice among 645,723 committed requests; the post-run audit passed (lab-500k, ramp-100, ramp-50)",
         "14,601 resource conflicts detected in lab-500k and 32,229 in ramp-100, each resolved by planning again",
         "Not injected in the laboratory",
         "Not isolated in the laboratory",
         "Not isolated; 499,696 of 500,001 plans assigned a resource (lab-500k)",
         "Not isolated; all 499,696 resolve requests succeeded (lab-500k)"]
for row, v in zip(t6b.rows[1:], lab6b):
    set_cell(row.cells[2], v)
done.append("Table 6b")

p162 = para("At the system level, an automated audit runs")
replace(p162, "the laboratory results are [placeholder: audit outcome per lab run, with run_id].",
        "in the laboratory, the post-run audit passed after every run.")
replace(p162, "; these logs are not a read of the bucket and do not replace the audit.",
        ", and the post-run audit of the bucket agreed.")

t6 = [t for t in d.tables if t.rows[0].cells[0].text.strip() == "Clients (stage)"][0]
for v in [["6 clients", "5.22 / 9.04", "6.44 / 8.68", "93.8 (median, node-side)", "16.9", "ramp-100"],
          ["12 clients", "6.26 / 10.85", "6.98 / 9.30", "94.2 (median, node-side)", "23.4", "ramp-100"],
          ["24 clients", "7.20 / 12.79", "7.16 / 9.79", "94.6 (median, node-side)", "34.0", "ramp-100"],
          ["48 clients", "8.95 / 16.35", "7.28 / 10.92", "95.2 (median, node-side)", "44.2", "ramp-100"],
          ["96 clients", "12.50 / 24.08", "7.26 / 13.72", "96.2 (median, node-side)", "56.5", "ramp-100"]]:
    add_row(t6, v)
done.append("Table 6 rows")
p169 = para("Thus, the shared store is the largest part of a normal request's latency")
replace(p169, p169.text,
        "Thus, the shared store is the largest part of a normal request's latency, and its cost grows with load: in ramp-100 the snapshot's median more than doubled from 6 to 96 clients, and because concurrent plans chose the same best resource, the share of commit attempts rejected as resource taken rose from 17% to 57%, so each committed request needed 1.2 to 2.2 commit attempts and throughput stayed near 165 requests per second. At a steady 105 requests per second in lab-500k, only 2.84% of attempts conflicted. The node-side share counts every snapshot and commit attempt of a request against that request's time on its winning node, as Figure 11 shows.")
cap11 = add_para_after(p169, "Figure 11. Snapshot time and the share of commit attempts rejected as resource taken, against concurrent clients (ramp-50, ramp-100).")
picture_before(cap11, "fig11-commit-path-cost.png")

t6d = table("Property")[0]
for row in t6d.rows:
    if row.cells[0].text.strip() == "S1":
        set_cell(row.cells[2], "Commit race test, 100 rounds; node logs, one commit for each of 645,723 committed requests in lab-500k, ramp-100 and ramp-50; post-run audit passed after every laboratory run")
done.append("Table 6d S1")
p181 = para("S1 inherits its strength from SeaweedFS's conditional write")
replace(p181, p181.text,
        "S1 inherits its strength from SeaweedFS's conditional write, which our race tests exercised directly (Sections 6a and 6b). In the laboratory, across 645,723 committed requests in three runs, including 147 injected mutes under load, no request_id was committed twice, and the post-run audit passed after every run. Thus, S1 holds across our node-failure model, while a recovery of the store itself lies outside the failures that we inject, and we did not run a SeaweedFS restart under load.")

# ---------------- Section 7 ----------------
replace(para("Our test plan has one row for each required Phase 1 scenario"),
        "One full laboratory run, lab-500k, has been completed, and hence the rows below report its outcome rather than marking a scenario as passed.",
        "The laboratory campaign comprised the long run lab-500k and three client ramps, and the rows below report their outcomes.")
t7 = table("Scenario")[0]
for row in t7.rows[1:]:
    k = row.cells[0].text.strip()
    if k.startswith("Normal operation"):
        set_cell(row.cells[4], "Partial: in the failure-free ramps each node won 27.85 to 38.03% (ramp-100, ramp-50), but 198 and 47 requests failed after three conflicting claims at the higher stages; with no node muted in lab-500k, shares were 19.57%, 51.17% and 29.27% and no request failed")
    elif k.startswith("Load imbalance"):
        set_cell(row.cells[3], "Node 2 wins well below 33% of at least 2,000 requests")
        set_cell(row.cells[4], "Pass on a single machine: node 2 won 24.0% of 19,289 requests in each of 3 repeats, against 33.1% under uniform load; 0 lost")
    elif k.startswith("Repeated failures"):
        replace(row.cells[4].paragraphs[0], "audit not available", "audit passed")
    elif k.startswith("Server recovery"):
        replace(row.cells[4].paragraphs[0], "audit not available", "audit passed")
    elif k.startswith("Scale and stress"):
        set_cell(row.cells[4], "Pass: 421,477 requests over three ramps of 6 to 96 clients, reported by stage; with 100 resources throughput saturated at about 165 requests/s (ramp-10, ramp-50, ramp-100); 500,001 requests at 105 requests/s (lab-500k)")
    elif k == "S1":
        set_cell(row.cells[4], "Node logs show one commit for each of 645,723 committed requests; post-run audit passed after every run")
done.append("Table 7")

# ---------------- Section 8 ----------------
p188 = para("The environment comprises six physical machines")
replace(p188, p188.text,
        "The experiments ran in the Systems Engineering Lab at AUC on six physical machines on a wired network, three running a node with its local SeaweedFS stack and three running load generators, all built in release mode with one shared configuration. Timing, load and shared-state values are those in Table 2b and Table 3, unless a run states otherwise. The load-imbalance test (E3) ran on a single machine, as its result describes.")
p190 = para("The load generator sends deterministic synthetic incidents")
replace(p190, "memory and network utilization are recorded on node 3 only,", "memory and network utilization are recorded by a system monitor on each cloud machine, and in lab-500k on node 3 only,")
replace(p190, "Our laboratory ramp uses stages of 1, 2, 4, 8 and 16 clients for 30 s each, and operations per run, repeats and policies are 500,001 requests in one run of about 79 minutes; three client machines ran 8 clients each at 35 requests per second; no latency warm-up was applied and no request was excluded as an outlier; [placeholder: failed-run rule]. The ramp was not run in the final experiment.",
        "The laboratory ramps used stages of 2, 4, 8, 16 and 32 clients on each client machine (6 to 96 in total) for 60 s each, with 10, 50 and 100 resources (ramp-10, ramp-50 and ramp-100, 421,477 requests), and the fixed-rate run lab-500k sent 500,001 requests in about 79 minutes from three client machines running 8 clients each at 35 requests per second, with 100 resources. No latency warm-up was applied and no request was excluded as an outlier; a run whose bucket had not been reset was discarded and repeated.")

t8a = table("Log")[0]
add_row(t8a, ["System monitor", "Each cloud machine, once per second", "node_id, wall_ts_ms, node_rss_kb, weed_rss_kb, lan_rx_bytes, lan_tx_bytes, lo_rx_bytes, lo_tx_bytes"])
done.append("Table 8a monitor row")

t8 = [t for t in d.tables if t.rows[0].cells[0].text.strip() == "Report ID" and len(t.columns) == 7 and t.rows[0].cells[1].text.strip() == "Step D ID"][0]
runs8 = {"E1": "ramp-100, ramp-50", "E2": "ramp-10, ramp-50, ramp-100", "E3": "e3-uniform-r1 to r3, e3-loaded-r1 to r3 (single machine)"}
for row in t8.rows[1:]:
    k = row.cells[0].text.strip()
    if k in runs8:
        set_cell(row.cells[6], runs8[k])
for row in t8.rows:                                   # drop the Step D ID column
    tc = row.cells[1]._tc
    tc.getparent().remove(tc)
grid = t8._tbl.tblGrid
grid.remove(grid.gridCol_lst[1])
done.append("Table 8: Step D column removed, run_ids")

set_after_label(para("E1, baseline."),
    " The failure-free ramps give the baseline: ramp-100 and ramp-50 answered 51,112 and 94,607 requests with each node winning 27.85 to 38.03% (Jain's index 0.999 and 0.984), and at their lightest stage of 6 clients the p50 was 13.8 and 10.7 ms. In lab-500k, the 248,713 requests that neither overlapped a mute nor began within 5 s after one had a mean of 14.42 ms, a p50 of 13.51 ms, a p95 of 19.85 ms and a p99 of 25.66 ms. Over all 500,001 requests, the mean was 30.56 ms, with a p50 of 13.94 ms, a p95 of 28.26 ms and a p99 of 322.74 ms, and no request failed. Throughput held at 105.00 requests per second (SD 0.19 across one-minute windows), and the three client machines agreed closely, with means from 30.21 to 30.87 ms and p50 values from 13.48 to 14.21 ms, as Figure 10 shows. Thus, the system served this load steadily, and the long tail comes from failures rather than from normal operation. Fairness appears in Table 3c.")
cap10 = add_para_after(para("E1, baseline."), "Figure 10. Latency and throughput in 10-minute windows of lab-500k (500,001 requests).")
picture_before(cap10, "fig10-stability.png")

set_after_label(para("E2, increasing load."),
    " With 10 resources, 98% of plans were empty and throughput rose with every stage, from 347 to 1,604 requests per second between 6 and 96 clients, with the median between 6.1 and 7.3 ms and a reliability of 99.997% (ramp-10). With 50 resources it rose from 192 to 434 requests per second (ramp-50). With 100 resources, 95% of plans assigned a resource and throughput saturated from the first stage, at 161 to 168 requests per second from 6 to 96 clients, while the median rose from 13.8 to 30.8 ms and the p95 from 27 ms to 2.1 s (ramp-100), as Figures 6 and 7 show. Hence, the saturation point depends on how many requests claim a resource: concurrent plans compete for the same best resource, the share of conflicting commits rises to 57%, and each request then needs more commit attempts (Table 6). Node CPU stayed between 39 and 62%, node memory under 150 MB, and SeaweedFS under 1.6 GB.")
set_after_label(para("E3, load imbalance."),
    " On a single machine laid out like the laboratory, with three node processes, three client processes and 100 resources, node 2's share fell to 24.0% in each of three repeated runs (23.9 to 24.1%, 19,289 requests), against 32.7 to 34.1% for every node in three uniform runs, with no request lost and the audit passing after every run (Section 3, Figures 8 and 12). Thus, the policy responds to a slower node within a single request's election, and the response is consistent across repeats.")
replace(para("E6, E7 and E8, recovery, repetition and load."), "The bucket audit is not available for this run, and E8 was not run,", "The post-run audit passed, and E8 was not run,")

p6 = para("Figure 6. Latency percentiles against concurrent clients.")
picture_before(p6, "fig6-latency-vs-clients.png")
replace(p6, "Not available: E2 was not run.", "ramp-10, ramp-50 and ramp-100.")
p7 = para("Figure 7. Throughput against concurrent clients")
picture_before(p7, "fig7-throughput-vs-clients.png")
replace(p7, "Not available: E2 was not run.", "With 100 resources it saturates at about 165 requests per second (ramp-10, ramp-50, ramp-100).")
p8 = para("Figure 8. Load distribution among peers")
picture_before(p8, "fig8-win-share.png")
replace(p8, "[placeholder: chart of win share from lab-500k; the imbalance run was not performed]",
        "Failure-free ramps with 100 and 50 resources, lab-500k with 147 mutes, and node 2 loaded (E3, single machine).")

t8b = table("Design claim")[0]
for row in t8b.rows[1:]:
    k = row.cells[0].text.strip()
    if k.startswith("The load-aware election moves work"):
        set_cell(row.cells[2], "e3-loaded-r1 to r3 (single machine)")
        set_cell(row.cells[3], "Node 2's share fell to 24.0%, against 33.1% under uniform load")
    elif k.startswith("The policy is fair under uniform load"):
        set_cell(row.cells[2], "ramp-100, ramp-50, lab-500k")
        set_cell(row.cells[3], "Jain's index 0.999 and 0.984 in the failure-free ramps; 0.917 in lab-500k, where shares followed measured load")
    elif k.startswith("Each request is committed at most once"):
        set_cell(row.cells[2], "lab-500k, ramp-100, ramp-50")
        set_cell(row.cells[3], "One commit per request among 645,723 committed requests; post-run audit passed")
    elif k.startswith("Store latency is a measurable share"):
        set_cell(row.cells[2], "lab-500k, ramp-100")
        set_cell(row.cells[3], "87.7% of first-attempt latency in lab-500k; 93.8 to 96.2% of node-side time in ramp-100")
done.append("Table 8b")

p213 = para("These measurements cover a fixed laboratory cluster")
replace(p213, "The final results come from one run at one load, so they show no spread across repeats and no saturation point. The planner ran at its lowest cost, and hence the results mainly reflect election and store costs rather than heavy computation. Memory and network were recorded on one node only, node memory grew during the run, and the bucket audit is not available.",
        "Failures were injected at one client load only, and the load-imbalance test ran on a single machine. A burst released after a bid-timeout wait competes for the same best resource, because the planner is deterministic, so 1,198 requests in lab-500k exhausted their 3 plan attempts and needed a client retry. Memory and network were recorded on one node only in lab-500k, and node memory grew during the run.")

# ---------------- Conclusion and appendix ----------------
p234 = para("In conclusion, we set out to determine")
replace(p234, "with saturation not reached at this highest tested load (lab-500k),", "with throughput saturating at about 165 requests per second once 95% of plans claimed a resource (ramp-100),")
replace(p234, "while the controlled load-imbalance experiment was not performed (lab-500k),", "while a node given extra planning cost fell to 24% of the wins in a single-machine test,")

replace(para("The clients labelled this run lab-500k"), "[placeholder: list the changes, including the resource count]",
        "namely the resource count raised from 10 to 100 (50 in ramp-50)")
t24 = [t for t in d.tables if t.rows[0].cells[0].text.strip() == "Report ID" and t.rows[0].cells[1].text.strip() == "run_id"][0]
rows24 = [["E4 to E10, E1 (outside failures)", "lab-500k (nodes: lab-test)", "Nov 4", "24 clients, 35 requests/s per machine, 500,001 requests, 100 resources, resolve after 1 s", "147 automatic mutes of 2 to 20 s", "1 run; 3 client machines", "MockResults/Final Results.zip"],
          ["E2", "ramp-10", "Nov 4", "Ramp 6 to 96 clients, 60 s per stage, 10 resources, resolve after 1 s; 275,513 requests", "None", "1 run", "MockResults/Results Ramp/Run2 (client CSVs)"],
          ["E1, E2", "ramp-100", "Nov 4", "Ramp 6 to 96 clients, 60 s per stage, 100 resources, resolve after 1 s; 51,310 requests", "None", "1 run", "MockResults/Results Ramp/Run4 (100 Resources), MockResults/Node*/Ramp Run 4*"],
          ["E1, E2", "ramp-50", "Nov 4", "Ramp 6 to 96 clients, 60 s per stage, 50 resources, resolve after 2 s; 94,654 requests", "None", "1 run", "MockResults/Results Ramp/Run5 50 Resources, MockResults/Node*/Ramp*5*"],
          ["E3", "e3-uniform-r1 to r3, e3-loaded-r1 to r3", "Nov 5", "Single machine: ramp 3 to 12 clients, 30 s per stage, 100 resources, resolve after 1 s; 39,215 requests", "None; node 2 at 30,000 planner iterations in the loaded runs", "3 + 3 runs", "docs/Phase1-report/e3-local/runs"]]
for c, v in zip(t24.rows[1].cells, rows24[0]):
    set_cell(c, v)
for r in rows24[1:]:
    add_row(t24, r)
done.append("Appendix B table")

for r in touched:
    r.font.highlight_color = WD_COLOR_INDEX.BRIGHT_GREEN
d.save(sys.argv[2])
print(len(done), "edits applied")
for x in done:
    print(" -", x)
