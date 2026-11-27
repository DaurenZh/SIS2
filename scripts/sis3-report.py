#!/usr/bin/env python3
"""Summarize actual SIS3 trial JSON; never substitute estimated timings."""
import csv
import json
from pathlib import Path
import statistics
import sys

out = Path(sys.argv[1])
experiment = json.loads((out / "experiment.json").read_text())
trials = [json.loads(p.read_text()) for p in sorted((out / "trials").glob("*/result.json"))]
if len(trials) != experiment.get("completed_trials"):
    raise SystemExit("incomplete experiment; refusing a final report")
groups = {}
for trial in trials:
    if not trial.get("row_growth_verified") or trial["summary"]["errors"]:
        raise SystemExit("trial has errors or unverified write counts")
    groups.setdefault((trial["layer"], trial["workload"], trial["concurrency"]), []).append(trial)

fields = ["repeat", "layer", "workload", "concurrency", "requests", "errors", "rps",
          "p50_ms", "p95_ms", "p99_ms", "max_ms", "pool_wait_count", "pool_wait_seconds",
          "pool_wait_ms_per_request", "sampled_peak_open", "sampled_peak_in_use", "retries"]


def flatten(t):
    row = {name: t[name] for name in fields if name in t}
    row.update(t["summary"])
    row["pool_wait_ms_per_request"] = t["pool_wait_seconds"] * 1000 / t["summary"]["requests"]
    return {name: row[name] for name in fields}


with (out / "raw.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fields)
    writer.writeheader()
    writer.writerows(flatten(t) for t in trials)

summary_fields = ["layer", "workload", "concurrency", "runs", "errors", "rps", "p50_ms", "p95_ms", "p99_ms", "pool_wait_ms_per_request"]
summary = []
for (layer, profile, concurrency), rows in sorted(groups.items()):
    if len(rows) != experiment["repetitions"]:
        raise SystemExit("missing repetitions")
    flat = [flatten(t) for t in rows]
    item = dict(layer=layer, workload=profile, concurrency=concurrency, runs=len(rows), errors=sum(t["summary"]["errors"] for t in rows))
    for metric in summary_fields[5:]:
        item[metric] = round(statistics.median(t[metric] for t in flat), 6)
    summary.append(item)
with (out / "summary.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=summary_fields)
    writer.writeheader()
    writer.writerows(summary)

with (out / "operations.csv").open("w", newline="") as f:
    columns = ["repeat", "workload", "concurrency", "operation", "requests", "percent", "errors", "p50_ms", "p95_ms", "p99_ms", "max_ms"]
    writer = csv.DictWriter(f, fieldnames=columns)
    writer.writeheader()
    for t in trials:
        for name, s in sorted(t["operations"].items()):
            writer.writerow({"repeat": t["repeat"], "workload": t["workload"], "concurrency": t["concurrency"],
                             "operation": name, "percent": round(s["requests"] * 100 / t["summary"]["requests"], 3), **s})

lines = ["SIS3 DATABASE BASELINE", "=" * 95, "",
         "These are baseline measurements. No tuning gain has been claimed or calculated.",
         "Each percentile below is the median of independent per-run percentiles, not a pooled percentile.",
         "Each run uses nearest-rank percentiles over ALL measured calls, including failures (zero expected).", "",
         f"Stage: {experiment['stage']}", f"Runs: {len(trials)}; warmup {experiment['warmup']}; measurement {experiment['duration']}",
         f"Machine: {experiment['processor']}; {experiment['machine']}", f"Go: {experiment['go']}",
         experiment["transport"], experiment["limits"], experiment["isolation"], experiment["monitoring"],
         "Pool: max-open=max-idle=1; connection idle timeout 1 minute; lifetime 5 minutes.",
         "Client: one attempt, 2-second deadline. No client or internal transaction retries.",
         "Core gRPC profiles: 1, 16, 64 clients; targeted like profiles: 16 clients; SQL probes: 1 client.", "",
         "LATENCY AND THROUGHPUT", "Layer Workload                 C Runs      RPS    p50 ms    p95 ms    p99 ms Pool wait ms/call"]
for r in summary:
    lines.append(f"{r['layer']:<5} {r['workload']:<23} {r['concurrency']:>2} {r['runs']:>4} {r['rps']:>9.1f} {r['p50_ms']:>9.3f} {r['p95_ms']:>9.3f} {r['p99_ms']:>9.3f} {r['pool_wait_ms_per_request']:>17.3f}")
lines += ["", f"Measured logical calls: {sum(t['summary']['requests'] for t in trials):,}",
          f"Errors: {sum(t['summary']['errors'] for t in trials)}; retries: {sum(t['retries'] for t in trials)}",
          f"Pool sampling errors: {sum(t['sampling_errors'] for t in trials)}", "",
          "WORKLOAD DEFINITIONS",
          "get: 80% of read targets from the first 20% of READY images; remaining 20% from the rest.",
          "owner-first: first page of the 50,000-image owner; API returns 20, SQL fetches 21 to detect a next page.",
          "owner-deep: same owner, cursor after 10,000 READY rows; same 20-item response size.",
          "mix: 85% GetImage, 10% ListUserImages, 3% new LikeImage, 1% CreateComment, 1% CreateImage.",
          "like-insert: distributed READY images and previously unused user/image pairs.",
          "like-hot-duplicate: repeat an existing like on one image; tests its row-lock path, not new-like throughput.",
          "expiry-candidates: SQL-only bounded lookup of the first 500 expired keys, returning key and expiry.",
          "like-probe: SQL-only lookup of a known image/user pair, used as a partitioning control later.",
          "SQL-only timings include the Go SQL client round trip; they are not gRPC latency.",
          "All trial row growth, including warmup, was checked against successful operation counts.", ""]

inspection_file = out / "inspection.json"
if inspection_file.exists():
    inspection = json.loads(inspection_file.read_text())
    lines += ["DATASET", "Relation             Rows   Table+aux MiB Index MiB Total MiB"]
    for r in inspection["relations"]:
        lines.append(f"{r['name']:<16} {r['rows']:>9,} {r['table_bytes']/1048576:>15.2f} {r['index_bytes']/1048576:>9.2f} {r['total_bytes']/1048576:>9.2f}")
    lines += [f"Image statuses: {inspection['image_status_counts']}",
              f"Expired idempotency rows at frozen seed cutoff: {inspection['expired_idempotency_records']:,} (5%).",
              "Seed timestamps cover 12 months; 99% of captions have 80 chars, 1% have 1000.",
              "IDs are prefixed text, not 16-byte UUID columns. Image bytes are not seeded or benchmarked.",
              "Counter totals and 200 individual image counters were verified against interaction rows.", "",
              "POSTGRESQL SETTINGS"]
    lines += [f"{name}={value}" for name, value in sorted(inspection["settings"].items())]


def nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


plan_summary = []
for path in sorted((out / "plans").glob("*.json")):
    if path.name.endswith("-query.json"):
        continue
    document = json.loads(path.read_text())[0]
    root = document["Plan"]
    tree = list(nodes(root))
    row = {"query": path.stem, "execution_ms": document["Execution Time"], "planning_ms": document["Planning Time"],
           "shared_hit_blocks": root.get("Shared Hit Blocks", 0), "shared_read_blocks": root.get("Shared Read Blocks", 0),
           "rows_removed_by_filter": sum(n.get("Rows Removed by Filter", 0) * n.get("Actual Loops", 1) for n in tree),
           "indexes": sorted(set(n["Index Name"] for n in tree if "Index Name" in n)),
           "nodes": [n["Node Type"] for n in tree]}
    plan_summary.append(row)
if plan_summary:
    (out / "plan-summary.json").write_text(json.dumps(plan_summary, indent=2) + "\n")
    lines += ["", "REPRESENTATIVE EXPLAIN ANALYZE PLANS (not client latency)"]
    for p in plan_summary:
        lines.append(f"{p['query']}: execution={p['execution_ms']:.3f} ms; hit/read blocks={p['shared_hit_blocks']}/{p['shared_read_blocks']}; rows filtered={p['rows_removed_by_filter']}; indexes={','.join(p['indexes']) or 'none'}; nodes={' -> '.join(p['nodes'])}")
    lines += ["Full JSON plans and exact SQL/parameters are in plans/.",
              "The expiry DELETE was really executed by EXPLAIN ANALYZE and then rolled back on a disposable clone.",
              "Representative EXPLAIN invocations may differ from cached generic application plans."]
lines += ["", "LIMITATIONS AND INTERPRETATION",
          "Closed-loop workers wait for responses; no independently fixed offered RPS. Coordinated omission can hide stalls.",
          "Ten-second workload warmup is not proof that the entire dataset is cached. OS/PG caches are not flushed.",
          "The laptop is shared. Three repetitions show variation, not a production capacity guarantee or significance test.",
          "Pool wait time is cumulative across concurrent callers; it can exceed wall time. Divide by requests for the table above.",
          "Connection peaks are sampled once per second; limits and before/after counters are also retained per trial.",
          "Fresh clones have identical logical seed data. Warmup writes and background activity are part of each trial.",
          "FILE_COPY checkpoints occur before timing, but clone creation changes cache state; this procedure must remain fixed later.",
          "Targeted hot-duplicate and distributed-insert like workloads differ in semantics; do not attribute their difference solely to contention.",
          "Compare later stages within the same workload, concurrency, pool/resource limits, and measurement layer.",
          "No REST/gRPC ranking is tested here, and the historical SQLite protocol results are not a tuning baseline.", "",
          "REPRODUCTION AND EVIDENCE",
          "make sis3-seed       # creates/verifies the dedicated immutable lab database",
          "make sis3-plans      # disposable clone, EXPLAIN ANALYZE JSON",
          "make sis3-baseline   # 48 trials; about 32 minutes of measurement/warmup plus cloning and checks",
          "The runner refuses to overwrite an existing experiment. Use --out for a separate rerun directory.",
          "raw.csv = individual repetitions; summary.csv = medians; operations.csv = mixed-operation breakdown.",
          "trials/*/result.json includes errors, pool waits, warmup counts, measured counts and verified row growth.",
          "experiment.json records environment, timings, source hashes and the trial matrix.", "",
          "References:",
          "https://www.postgresql.org/docs/18/using-explain.html",
          "https://www.postgresql.org/docs/18/sql-explain.html",
          "https://www.postgresql.org/docs/18/sql-analyze.html",
          "https://www.postgresql.org/docs/18/sql-createdatabase.html",
          "https://pkg.go.dev/database/sql#DBStats", ""]
(out / "REPORT.txt").write_text("\n".join(lines))
print(f"Wrote {out}/REPORT.txt, raw.csv, summary.csv and operations.csv")
