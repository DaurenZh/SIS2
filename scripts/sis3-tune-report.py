#!/usr/bin/env python3
"""Summarize recorded SIS3 tuning trials, query plans, and physical sizes."""
import csv
import json
from pathlib import Path
from statistics import median
import sys


PLAN_NAMES = {
    "expiry-index": ("expiry_candidates", "expiry_delete_all"),
    "ready-index": ("owner_large_first", "owner_deep_cursor"),
    "partition": ("like_pair_probe",),
}
NOTES = {
    "expiry-index": [
        "The key starts with expires_at and orders matching rows by expiry and key. Inspect the candidate plan for a sorted index scan versus heap scan and sort.",
        "The separate DELETE plan exercises the current whole-expiry prune statement and rolls back. The capped candidate probe does not delete data.",
        "Every replay insert maintains the added index. The create workload includes the rest of the service transaction and its commit.",
    ],
    "ready-index": [
        "The partial index contains READY rows. The existing full owner index is present in both variants, and the cursor already uses tuple comparison.",
        "Completing a unique PENDING image moves it into the partial index. The complete workload measures that transition through the service.",
    ],
    "partition": [
        "Compare the accessed likes relations in the pair lookup with the partition count. An equality on image_id can eliminate all nonmatching hash leaves.",
        "Lookup already had a composite primary-key index, and LikeImage still writes the parent image counter. A narrower index alone does not guarantee an end-to-end gain.",
        "Partitioning copies rows and rebuilds physical indexes. DDL time, free space, visibility, and index bloat can also affect the comparison.",
    ],
    "pool": [
        "The database uses the same CPU and memory limit at each pool cap. Compare tail latency, throughput, sampled peak connections, and wait per request together.",
        "There are at most 64 clients. A pool limit of 100 is a ceiling and the sampled peak reports how many connections were actually opened.",
    ],
    "replica": [
        "Both variants run with the standby streaming. The replica variant can route eligible lists to the standby, while fresh reads and writes use the primary.",
        "The topology has additional PostgreSQL resources compared with the single-primary stages. Routing and replay-lag counters are preserved per trial.",
        "An asynchronous standby replays commits after the primary acknowledges them. A freshness-sensitive read belongs on the primary.",
    ],
}


def load(path):
    return json.loads(path.read_text())


def write_csv(path, rows):
    with path.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def flatten(record, folder):
    fields = ("variant", "repeat", "workload", "layer", "concurrency", "configured_pool",
              "started_at", "elapsed_seconds", "attempts", "retries", "rps", "pool_wait_count",
              "pool_wait_seconds", "sampled_peak_open", "sampled_peak_in_use", "sampling_errors",
              "row_growth_verified")
    row = {name: record.get(name) for name in fields}
    row.update(record["summary"])
    row["pool_wait_ms_per_request"] = 1000 * row["pool_wait_seconds"] / max(row["requests"], 1)
    row["trial"] = folder.name
    return row


def summarize(rows, variants, profiles, repetitions):
    summary = []
    metrics = ("rps", "p50_ms", "p95_ms", "p99_ms", "pool_wait_count", "pool_wait_ms_per_request",
               "sampled_peak_open", "sampled_peak_in_use")
    for workload, concurrency in profiles:
        for variant, pool in variants:
            group = [row for row in rows if (row["variant"], row["workload"], row["concurrency"])
                     == (variant, workload, concurrency)]
            if sorted(row["repeat"] for row in group) != list(range(1, repetitions + 1)):
                raise SystemExit(f"Missing, repeated, or extra trials for {variant}, {workload}, C{concurrency}.")
            result = dict(variant=variant, workload=workload, layer=group[0]["layer"],
                          concurrency=concurrency, configured_pool=pool, runs=len(group),
                          requests=sum(row["requests"] for row in group),
                          errors=sum(row["errors"] for row in group))
            result.update({name: median(row[name] for row in group) for name in metrics})
            summary.append(result)
    return summary


def comparisons(summary, control):
    lookup = {(row["variant"], row["workload"], row["concurrency"]): row for row in summary}
    rows = []
    for after in summary:
        if after["variant"] == control:
            continue
        before = lookup[(control, after["workload"], after["concurrency"])]
        row = dict(control=control, variant=after["variant"], workload=after["workload"],
                   layer=after["layer"], concurrency=after["concurrency"])
        for key in ("p95_ms", "p99_ms", "rps", "pool_wait_ms_per_request"):
            row[f"control_{key}"] = before[key]
            row[f"variant_{key}"] = after[key]
        for key in ("p95_ms", "p99_ms"):
            row[f"{key[:-3]}_change_percent"] = 100 * (after[key] / before[key] - 1)
        row["rps_ratio"] = after["rps"] / before["rps"]
        rows.append(row)
    return rows


def plan_nodes(node):
    yield node
    for child in node.get("Plans", []):
        yield from plan_nodes(child)


def describe_plan(path):
    report = load(path)[0]
    root = report["Plan"]
    tree = list(plan_nodes(root))
    names = " → ".join(node["Node Type"] for node in tree)
    indexes = ", ".join(sorted({node["Index Name"] for node in tree if "Index Name" in node})) or "none"
    relations = ", ".join(sorted({node["Relation Name"] for node in tree if "Relation Name" in node})) or "none"
    filtered = sum(node.get("Rows Removed by Filter", 0) * node.get("Actual Loops", 1) for node in tree)
    lines = [f"  {path.stem}: {names}. Indexes {indexes}. Relations {relations}.",
             f"    Output rows {root['Actual Rows']:g}, approximately {filtered:g} rows filtered, "
             f"{root.get('Shared Hit Blocks', 0):,}/{root.get('Shared Read Blocks', 0):,} shared hit/read blocks. "
             f"Execution {report['Execution Time']:.3f} ms."]
    for node in tree:
        if "Index Cond" in node:
            lines.append(f"    Index condition {node['Index Cond']}.")
        if "Heap Fetches" in node:
            lines.append(f"    Heap fetches {node['Heap Fetches']:,}.")
    if "WAL Bytes" in root:
        inputs = sum(node.get("Actual Rows", 0) * node.get("Actual Loops", 1) for node in root.get("Plans", []))
        lines.append(f"    Write input rows {inputs:g}. WAL {root['WAL Bytes']:,} bytes, "
                     f"{root.get('WAL Records', 0):,} records and {root.get('WAL FPI', 0):,} full-page images.")
    return lines


def plan_evidence(folder, stage, variants):
    lines = ["", "REPRESENTATIVE QUERY PLANS AND STORAGE",
             "EXPLAIN execution is database-side. Full plans and bound parameters are in each variant's plans directory."]
    if (folder / "setup.json").exists():
        setup = load(folder / "setup.json")
        lines.append(f"Treatment setup using {setup['ddl_file']} took {setup['ddl_seconds']:.3f} seconds outside the timed trials.")
    identifier = {"expiry-index": "idempotency", "ready-index": "images", "partition": "likes"}[stage]
    for variant, _ in variants:
        location = folder / "plans" / variant
        lines.append(f"{variant}")
        for name in PLAN_NAMES[stage]:
            lines += describe_plan(location / "plans" / f"{name}.json")
        if (location / "write-plan.json").exists():
            lines += describe_plan(location / "write-plan.json")
        catalog = load(location / "catalog.json")
        relations = [item for item in catalog["relations"]
                     if item["name"] == identifier or item["name"].startswith(identifier + "_")]
        names = {item["name"] for item in relations}
        # Partitioned parents have no physical indexes. Sum the physical relation sizes once.
        heap_bytes = sum(item["heap_bytes"] or 0 for item in relations)
        index_bytes = sum(item["index_bytes"] or 0 for item in relations)
        lines.append(f"  {identifier} storage including children: {heap_bytes:,} heap bytes, {index_bytes:,} index bytes.")
        for item in catalog["indexes"]:
            if any(item["name"].startswith(name + "_") for name in names):
                lines.append(f"    {item['name']}: {item['bytes'] or 0:,} bytes.")
        for partition in catalog.get("partitions") or []:
            lines.append(f"    {partition['name']}: {partition['bound']}, estimated {partition['estimated_rows']:,.0f} rows.")
    lines.append("Rolled-back diagnostic writes still generate WAL. Full-page images depend on page state and checkpoints.")
    return lines


def replica_evidence(folder):
    lines = ["", "REPLICA ROUTING METRICS BY TRIAL",
             "Counters include warmup. The observed lag is the last health sample when the trial ended."]
    for path in sorted((folder / "trials").glob("*/metrics.txt")):
        metrics = {}
        for line in path.read_text().splitlines():
            if line.startswith("sis3_replica_"):
                key, value = line.split(maxsplit=1)
                metrics[key] = float(value)
        if metrics:
            lines.append(f"  {path.parent.name}: {metrics.get('sis3_replica_lists_total', 0):,.0f} replica lists, "
                         f"{metrics.get('sis3_replica_fallbacks_total', 0):,.0f} primary fallbacks, "
                         f"last lag {metrics.get('sis3_replica_lag_bytes', -1):,.0f} bytes.")
    return lines


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 scripts/sis3-tune-report.py RESULTS_DIRECTORY")
    folder = Path(sys.argv[1])
    config = load(folder / "experiment.json")
    stage, variants, profiles = config["stage"], config["variants"], config["profiles"]
    rows = [flatten(load(path), path.parent) for path in sorted((folder / "trials").glob("*/result.json"))]
    if rows:
        write_csv(folder / "raw.csv", rows)
    expected = len(variants) * len(profiles) * config["repetitions"]
    if len(rows) != expected or config.get("completed_trials") != expected:
        raise SystemExit(f"Incomplete experiment: {len(rows)} trial files out of {expected}. Inspect raw.csv and trial logs.")
    if any(row["requests"] < 1 or min(row["p95_ms"], row["p99_ms"], row["rps"]) <= 0 for row in rows):
        raise SystemExit("A trial lacks usable latency or throughput samples. Inspect raw.csv and trial logs.")
    summary = summarize(rows, variants, profiles, config["repetitions"])
    compared = comparisons(summary, variants[0][0])
    write_csv(folder / "summary.csv", summary)
    write_csv(folder / "comparison.csv", compared)
    lines = [f"SIS3 {stage.upper()} EXPERIMENT", "",
             f"Trials {len(rows)}, measured requests {sum(row['requests'] for row in rows):,}, "
             f"errors {sum(row['errors'] for row in rows):,}, retries {sum(row['retries'] for row in rows):,}, "
             f"pool sampling failures {sum(row['sampling_errors'] for row in rows):,}.",
             f"Warmup {config['warmup']}, measurement {config['duration']}, "
             f"repetitions per variant and configuration {config['repetitions']}.",
             "Each trial uses a fresh database clone and the shared seed manifest. Variants alternate order by repetition.",
             "Latency percentiles are medians of per-trial nearest-rank percentiles. RPS counts completed requests per second.",
             "Workers wait for replies, so this closed-loop workload can underrepresent stalls at a fixed arrival rate.",
             "The layer column distinguishes direct SQL probes from full gRPC requests.",
             "Pool wait ms/request divides cumulative wait time by the request count. Peak connections are sampled."]
    for name, resource in config.get("resources", {}).items():
        lines.append(f"{name} container limit {resource['cpu_nanos'] / 1e9:g} CPUs and {resource['memory_bytes'] / 2**30:g} GiB memory.")
    lines += ["", "MEDIAN RESULTS", f"{'Variant':<10} {'Workload':<19} {'Layer':<4} {'C':>2} {'p95 ms':>9} "
              f"{'p99 ms':>9} {'RPS':>10} {'Wait ms/req':>12} {'Wait count':>11} {'Peak open':>10} {'Errors':>6}"]
    for row in summary:
        lines.append(f"{row['variant']:<10} {row['workload']:<19} {row['layer']:<4} {row['concurrency']:>2} "
                     f"{row['p95_ms']:>9.3f} {row['p99_ms']:>9.3f} {row['rps']:>10.1f} "
                     f"{row['pool_wait_ms_per_request']:>12.3f} {row['pool_wait_count']:>11,.1f} "
                     f"{row['sampled_peak_open']:>10g} {row['errors']:>6}")
    lines += ["", f"CHANGE VS {variants[0][0].upper()} FROM CONFIGURATION MEDIANS",
              "Negative latency change means faster. The RPS ratio is variant RPS divided by control RPS."]
    for row in compared:
        lines.append(f"  {row['variant']} {row['workload']} C{row['concurrency']}: "
                     f"p95 {row['p95_change_percent']:+.1f}%, p99 {row['p99_change_percent']:+.1f}%, RPS {row['rps_ratio']:.2f}x.")
    if stage in PLAN_NAMES:
        lines += plan_evidence(folder, stage, variants)
    if stage == "replica":
        lines += replica_evidence(folder)
        lines.append("Pool measurements in the API trials describe the primary pool, including any health checks it handles.")
    lines += ["", "INTERPRETATION", *NOTES[stage], "",
              "See raw.csv for every repetition, summary.csv for medians, comparison.csv for changes, and trials/ for complete records."]
    (folder / "REPORT.txt").write_text("\n".join(lines) + "\n")
    print(f"Wrote report and CSVs in {folder}")


if __name__ == "__main__":
    main()
