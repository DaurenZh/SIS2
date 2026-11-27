#!/usr/bin/env python3
"""Report the paired cursor-predicate experiment from recorded trial JSON."""
import csv
import datetime
import json
import re
from pathlib import Path
import statistics
import sys


def fail(message):
    raise SystemExit(message)


def median(values):
    return statistics.median(values)


def reduction(before, after):
    if before <= 0:
        fail("cannot calculate a latency reduction from a nonpositive baseline")
    return 100 * (before - after) / before


def nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def plan_summary(path):
    document = json.loads(path.read_text())[0]
    root = document["Plan"]
    tree = list(nodes(root))
    return {
        "execution_ms": document["Execution Time"],
        "planning_ms": document["Planning Time"],
        "returned_rows": root["Actual Rows"],
        "shared_hit_blocks": root.get("Shared Hit Blocks", 0),
        "shared_read_blocks": root.get("Shared Read Blocks", 0),
        "rows_removed_by_filter_approx": sum(n.get("Rows Removed by Filter", 0) * n.get("Actual Loops", 1) for n in tree),
        "nodes": [n["Node Type"] for n in tree],
        "indexes": sorted({n["Index Name"] for n in tree if "Index Name" in n}),
        "index_conditions": sorted({n["Index Cond"] for n in tree if "Index Cond" in n}),
    }


def order_of_pair(before, after):
    def started(row):
        # Go RFC3339Nano trims fractional trailing zeroes. Python 3.9 needs
        # six fractional digits; microsecond precision is sufficient to order
        # paired trials that are separated by tens of seconds.
        value = row["started_at"].replace("Z", "+00:00")
        value = re.sub(r"\.(\d+)", lambda match: "." + match.group(1).ljust(6, "0")[:6], value)
        return datetime.datetime.fromisoformat(value)
    return "baseline,tuple" if started(before) < started(after) else "tuple,baseline"


def write_csv(path, fields, rows):
    with path.open("w", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main():
    if len(sys.argv) != 2:
        fail("usage: python3 scripts/sis3-cursor-report.py RESULT_DIRECTORY")
    out = Path(sys.argv[1])
    experiment = json.loads((out / "experiment.json").read_text())
    repetitions = experiment["repetitions"]
    matrix = [tuple(item) for item in experiment["matrix"]]
    if repetitions < 1 or not matrix or len(matrix) != len(set(matrix)):
        fail("invalid repetition count or matrix")
    if not experiment.get("one_production_change_verified"):
        fail("production source change has not been verified")
    expected = {(profile, concurrency, repeat, variant)
                for profile, concurrency in matrix
                for repeat in range(1, repetitions + 1)
                for variant in ("baseline", "tuple")}
    paths = sorted((out / "trials").glob("*/result.json"))
    if len(paths) != len(expected) or experiment.get("completed_trials") != len(expected):
        fail("incomplete experiment; refusing a final comparison")
    records = {}
    for path in paths:
        row = json.loads(path.read_text())
        key = (row["workload"], row["concurrency"], row["repeat"], row["variant"])
        if key not in expected or key in records:
            fail(f"unexpected or duplicate trial: {path}")
        if row.get("row_growth_verified") is not True or any(row["row_growth_including_warmup"].values()):
            fail(f"read-only trial has unverified or unexpected row growth: {path}")
        if row["summary"]["requests"] <= 0 or row["summary"]["errors"] or row["retries"] or row["sampling_errors"]:
            fail(f"trial has no samples, errors, retries or sampling failures: {path}")
        if any(stats["errors"] for stats in row["warmup_operations"].values()):
            fail(f"warmup has errors: {path}")
        if row["attempts"] != row["summary"]["requests"]:
            fail(f"attempt count differs from logical calls: {path}")
        if row["pool_before"]["limit"] != 1 or row["pool_after"]["limit"] != 1:
            fail(f"pool setting changed: {path}")
        if row.get("schema_sha256") != experiment["schema_sha256"]:
            fail(f"schema fingerprint differs: {path}")
        records[key] = row
    if set(records) != expected:
        fail("missing paired trial")
    if len({r["dataset_version"] for r in records.values()}) != 1:
        fail("dataset versions differ")

    raw_fields = ["repeat", "variant", "layer", "workload", "concurrency", "requests", "errors", "rps",
                  "p50_ms", "p95_ms", "p99_ms", "max_ms", "pool_wait_count", "pool_wait_seconds",
                  "sampled_peak_open", "sampled_peak_in_use", "attempts", "retries", "schema_sha256", "result_json"]
    raw = []
    for key, row in sorted(records.items()):
        item = {name: row[name] for name in raw_fields if name in row}
        item.update(row["summary"])
        # Preserve every raw field, including nested warmup/pool details, rather
        # than discarding information while flattening the convenient columns.
        item["result_json"] = json.dumps(row, sort_keys=True, separators=(",", ":"))
        raw.append({name: item[name] for name in raw_fields})
    write_csv(out / "raw.csv", raw_fields, raw)

    paired = []
    for profile, concurrency in matrix:
        for repeat in range(1, repetitions + 1):
            before = records[(profile, concurrency, repeat, "baseline")]
            after = records[(profile, concurrency, repeat, "tuple")]
            if before["rps"] <= 0:
                fail("cannot calculate speedup from nonpositive throughput")
            paired.append({
                "workload": profile, "concurrency": concurrency, "repeat": repeat,
                "role": "environment-control" if profile == "get" else "cursor-query",
                "order": order_of_pair(before, after),
                "baseline_p95_ms": before["summary"]["p95_ms"], "tuple_p95_ms": after["summary"]["p95_ms"],
                "p95_reduction_percent": reduction(before["summary"]["p95_ms"], after["summary"]["p95_ms"]),
                "baseline_p99_ms": before["summary"]["p99_ms"], "tuple_p99_ms": after["summary"]["p99_ms"],
                "p99_reduction_percent": reduction(before["summary"]["p99_ms"], after["summary"]["p99_ms"]),
                "baseline_rps": before["rps"], "tuple_rps": after["rps"], "rps_speedup": after["rps"] / before["rps"],
            })
    write_csv(out / "paired.csv", list(paired[0]), paired)

    comparisons = []
    for profile, concurrency in matrix:
        pair_rows = [p for p in paired if p["workload"] == profile and p["concurrency"] == concurrency]
        item = {"workload": profile, "concurrency": concurrency, "runs_per_variant": repetitions,
                "role": "environment-control" if profile == "get" else "cursor-query"}
        for variant in ("baseline", "tuple"):
            rows = [records[(profile, concurrency, repeat, variant)] for repeat in range(1, repetitions + 1)]
            for metric in ("p50_ms", "p95_ms", "p99_ms"):
                item[f"{variant}_{metric}"] = median(r["summary"][metric] for r in rows)
            item[f"{variant}_rps"] = median(r["rps"] for r in rows)
        for metric in ("p95_reduction_percent", "p99_reduction_percent", "rps_speedup"):
            item[f"median_paired_{metric}"] = median(p[metric] for p in pair_rows)
        comparisons.append(item)
    write_csv(out / "comparison.csv", list(comparisons[0]), comparisons)

    plans = {}
    inspections = {}
    for variant in ("baseline", "tuple"):
        plans[variant] = plan_summary(out / "plans" / variant / "plans" / "owner_deep_cursor.json")
        inspections[variant] = json.loads((out / "plans" / variant / "inspection.json").read_text())
    if inspections["baseline"]["index_definitions"] != inspections["tuple"]["index_definitions"]:
        fail("before/after index definitions differ")
    if inspections["baseline"]["dataset"] != inspections["tuple"]["dataset"]:
        fail("before/after dataset manifests differ")
    (out / "plan-comparison.json").write_text(json.dumps(plans, indent=2) + "\n")

    lines = ["SIS3 CURSOR-PREDICATE EXPERIMENT", "=" * 115, "",
             "One application change: replace the cursor OR predicate with a row-value comparison.",
             "Before: created_at < $2 OR (created_at = $2 AND image_id < $3)",
             "After:  (created_at, image_id) < ($2, $3)",
             "Both columns are NOT NULL; the timestamp and ID form the same descending pagination order.", "",
             f"Trials: {len(records)}; repetitions per variant/configuration: {repetitions}",
             f"Warmup: {experiment['warmup']}; measurement: {experiment['duration']}",
             "Pool max-open=max-idle=1; one primary limited to two CPUs and 2 GiB; no new indexes.",
             "Same seed template, fresh FILE_COPY clone per trial, same gRPC load-client binary.",
             "One attempt per operation, two-second deadline; server/client GOMAXPROCS=2 each.",
             "Paired variants alternate order across repetitions. Raw start times and order are retained.",
             f"Schema SHA256: {experiment['schema_sha256']}",
             f"Seed manifest SHA256: {experiment['seed_manifest_sha256']}",
             f"Server binary SHA256: {json.dumps(experiment['server_binary_sha256'], sort_keys=True)}", "",
             "MEDIAN LATENCIES (medians of independent per-run nearest-rank percentiles; never pooled)",
             "Workload       C   Before p95   After p95   Before p99   After p99    Before RPS    After RPS"]
    for r in comparisons:
        lines.append(f"{r['workload']:<12} {r['concurrency']:>3} {r['baseline_p95_ms']:>12.3f} {r['tuple_p95_ms']:>11.3f} {r['baseline_p99_ms']:>12.3f} {r['tuple_p99_ms']:>11.3f} {r['baseline_rps']:>13.1f} {r['tuple_rps']:>12.1f}")
    lines += ["", "PAIRED EFFECTS (median of each matched pair's ratio; not the ratio of the medians)",
              "Positive latency reduction means lower latency; negative means a regression.",
              "Workload       C   p95 reduction %   p99 reduction %   RPS ratio   Role"]
    for r in comparisons:
        lines.append(f"{r['workload']:<12} {r['concurrency']:>3} {r['median_paired_p95_reduction_percent']:>17.2f} {r['median_paired_p99_reduction_percent']:>17.2f} {r['median_paired_rps_speedup']:>11.3f}   {r['role']}")
    lines += ["", "EVERY PAIRED REPETITION (variation remains visible)",
              "Workload       C Rep Order            Before p99 After p99 p99 reduction % RPS ratio"]
    for p in paired:
        lines.append(f"{p['workload']:<12} {p['concurrency']:>3} {p['repeat']:>3} {p['order']:<16} {p['baseline_p99_ms']:>10.3f} {p['tuple_p99_ms']:>9.3f} {p['p99_reduction_percent']:>15.2f} {p['rps_speedup']:>9.3f}")
    lines += ["", "MECHANISM FROM REPRESENTATIVE EXPLAIN ANALYZE (PostgreSQL execution, not gRPC latency)"]
    for variant, p in plans.items():
        lines += [f"{variant}: execution={p['execution_ms']:.3f} ms; rows returned={p['returned_rows']}; approximate rows filtered={p['rows_removed_by_filter_approx']}",
                  f"  shared buffers hit/read={p['shared_hit_blocks']}/{p['shared_read_blocks']}; indexes={','.join(p['indexes'])}",
                  f"  nodes: {' -> '.join(p['nodes'])}"]
        lines.extend(f"  Index Cond: {condition}" for condition in p["index_conditions"])
    boundary_used = any("created_at" in c and "image_id" in c for c in plans["tuple"]["index_conditions"])
    if boundary_used:
        lines += ["The tuple plan includes the cursor timestamp and ID in Index Cond.",
                  "The existing owner/time/ID B-tree can seek to the cursor boundary, avoiding earlier rows.",
                  "Any remaining status filter still checks READY rows; this experiment adds no partial index."]
    else:
        lines += ["The observed tuple plan does not show both cursor columns in Index Cond.",
                  "Inspect the full plans before attributing timing changes to a more selective index boundary."]
    lines += ["", f"Measured calls across both variants: {sum(r['summary']['requests'] for r in records.values()):,}",
              "Errors: 0; retries: 0; pool sampling failures: 0; unexpected table growth: 0.", "",
              "INTERPRETATION AND LIMITS",
              "GET C16 is unchanged and is an environmental control. Its difference is not a cursor optimization gain.",
              "Scope is deep pagination; pool, index, partition and replica experiments remain separate stages.",
              "Use this newly paired comparison for attribution; historical baseline timings remain preserved separately.",
              "Three repetitions expose variation and do not establish statistical significance or production capacity.",
              "Closed-loop workers wait for replies; stalls can be hidden by coordinated omission. Offered RPS is not fixed.",
              "Warmup does not prove the whole dataset is cached. OS/PG caches are not flushed between clones.",
              "Plan buffer hits count accesses, not distinct pages; parallel row-removal counts are rounded per-loop averages.",
              "EXPLAIN plans are representative invocations. Cached generic application plans may differ.",
              "REPORT.txt is readable evidence; raw.csv preserves each full result as JSON alongside convenient columns.",
              "comparison.csv contains per-variant medians and median paired effects; paired.csv retains every pair.",
              "plans/<variant>/ contains exact SQL, parameters, plans, targets, and schema/index inspection.", ""]
    (out / "REPORT.txt").write_text("\n".join(lines))
    print(f"Wrote {out}/REPORT.txt, raw.csv, comparison.csv and paired.csv")


if __name__ == "__main__":
    main()
