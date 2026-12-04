#!/usr/bin/env python3
"""Run the controlled SIS4 load experiment against the dedicated kind cluster."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
HPA = ROOT / "k8s/sis4/hpa.yaml"
POD_PROBE = "/api/v1/namespaces/sis4/pods/{pod}:9095/proxy/metrics"
VARIANTS = ("one-uncached", "one-cached", "autoscaled")
COUNTER_PREFIXES = (
    "sis2_requests_total", "sis3_db_pool_", "sis4_cache_operations_total",
    "sis4_admission_rejected_total", "process_cpu_seconds_total",
)


def now():
    return datetime.now(timezone.utc).isoformat()


def kube(*args, **kwargs):
    return subprocess.run(
        ["kubectl", "--kubeconfig", str(ROOT / ".tools/sis4/kubeconfig"),
         "--context", "kind-sis4", "--namespace", "sis4", *map(str, args)],
        check=True, text=True, timeout=190, **kwargs,
    )


def read_kube(*args):
    return kube(*args, capture_output=True).stdout


def api_pods():
    pods = json.loads(read_kube("get", "pods", "-l", "app=sis4-api", "-o", "json"))
    return [pod for pod in pods["items"] if pod["metadata"].get("deletionTimestamp") is None]


def ready(pod):
    return any(condition["type"] == "Ready" and condition["status"] == "True"
               for condition in pod["status"].get("conditions", []))


def scrape(name):
    try:
        raw = read_kube("--request-timeout=3s", "get", "--raw", POD_PROBE.format(pod=name))
        return [line for line in raw.splitlines() if line.startswith(COUNTER_PREFIXES)]
    except subprocess.CalledProcessError as exc:
        return {"error": exc.stderr.strip()}


def snapshot():
    pods = api_pods()
    names = [pod["metadata"]["name"] for pod in pods if ready(pod)]
    try:
        raw = read_kube("--request-timeout=3s", "get", "--raw",
                        "/apis/metrics.k8s.io/v1beta1/namespaces/sis4/pods")
        resource_metrics = json.loads(raw)["items"]
    except subprocess.CalledProcessError as exc:
        resource_metrics = {"error": exc.stderr.strip()}
    with ThreadPoolExecutor(max_workers=4) as pool:
        counters = dict(zip(names, pool.map(scrape, names)))
    return {"at": now(), "ready_api_pods": names,
            "api_pods": [p["metadata"]["name"] for p in pods],
            "hpa": json.loads(read_kube("get", "hpa", "-o", "json"))["items"],
            "resource_metrics": resource_metrics, "counters": counters}


def set_cache(enabled):
    kube("set", "env", "deployment/api",
         "REDIS_URL=redis://redis:6379/0" if enabled else "REDIS_URL-")
    kube("rollout", "status", "deployment/api", "--timeout=180s")


def fixed_one():
    kube("delete", "-f", HPA, "--ignore-not-found=true")
    kube("scale", "deployment/api", "--replicas=1")
    kube("rollout", "status", "deployment/api", "--timeout=180s")


def sql(statement):
    kube("exec", "-i", "deployment/postgres", "--", "psql", "-U", "sis4", "-d", "sis4",
         "-v", "ON_ERROR_STOP=1", input=statement)


def reset_benchmark_writes():
    # Isolate fixture reads from created PENDING rows. Reset only the reserved
    # benchmark writer and its replay keys between comparisons.
    sql("DELETE FROM idempotency WHERE key LIKE 'sis4-load-%';\n"
        "DELETE FROM images WHERE owner_id = 'sis4-bench-writer' AND status = 'PENDING';\n"
        "VACUUM (ANALYZE) images;\nVACUUM (ANALYZE) idempotency;\n")


def trial(out, name, rate, seconds, vus, *, record=True):
    run_id = f"sis4-load-{name}-{uuid4().hex[:10]}"
    summary = out / f"{run_id}.json"
    cmd = ["docker", "run", "--rm", "--network", "kind", "--user", f"{os.getuid()}:{os.getgid()}",
           "-v", f"{ROOT / 'scripts/sis4-load.js'}:/work/test.js:ro",
           "-v", f"{out}:/out", "-e", "BASE_URL=http://sis4-control-plane:30084",
           "-e", f"TRIAL={run_id}", "-e", f"RATE={rate}", "-e", f"SECONDS={seconds}",
           "-e", f"VUS={vus}", "grafana/k6:2.2.0", "run", "--quiet", "/work/test.js"]
    print(f"{name}: {rate} arrivals/s for {seconds}s, up to {vus} VUs", flush=True)
    pre = snapshot() if record else None
    start = time.monotonic()
    samples = []
    with (out / f"{name}.log").open("w") as log:
        with subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT) as load:
            while load.poll() is None:
                try:
                    load.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    if record:
                        samples.append(snapshot())
                if time.monotonic() - start > seconds + 35:
                    load.terminate()
                    raise RuntimeError(f"{name} exceeded the allotted time")
            if load.returncode != 0:
                raise RuntimeError(f"{name} failed, see {log.name}")
    post = snapshot() if record else None
    metrics = json.loads(summary.read_text())["metrics"]
    if record:
        trace = {"offered_rps": rate, "duration_s": seconds, "vus": vus,
                 "before": pre, "during": samples, "after": post, "metrics": metrics}
        (out / f"{name}.json").write_text(json.dumps(trace, indent=2) + "\n")
    summary.unlink()
    if record:
        summary_values = {key: metric["values"] for key, metric in metrics.items()
                          if key.startswith("sis4_") or key in ("dropped_iterations", "http_req_duration")}
        print(json.dumps({name: summary_values}), flush=True)
    return metrics


def counter_total(snapshot, metric):
    return sum(float(line.rsplit(" ", 1)[1])
               for lines in snapshot["counters"].values() if isinstance(lines, list)
               for line in lines if line.startswith(metric + " ") or line.startswith(metric + "{"))


def write_summary(out):
    rows = []
    for name in VARIANTS:
        trace = json.loads((out / f"{name}.json").read_text())
        metrics = trace["metrics"]
        def value(metric, field="count"):
            return metrics.get(metric, {}).get("values", {}).get(field, 0)

        row = {
            "variant": name,
            "offered_rps": trace["offered_rps"],
            "successful_rps": round(value("sis4_succeeded", "rate"), 2),
            "started": value("http_reqs"),
            "succeeded": value("sis4_succeeded"),
            "rejected_429": value("sis4_rejected"),
            "timed_out": value("sis4_timed_out"),
            "other_errors": value("sis4_other_errors"),
            "dropped_arrivals": value("dropped_iterations"),
            "success_p95_ms": round(value("sis4_success_ms", "p(95)"), 3),
            "success_p99_ms": round(value("sis4_success_ms", "p(99)"), 3),
            "peak_ready_api_pods": max(len(sample["ready_api_pods"])
                                       for sample in (trace["before"], *trace["during"], trace["after"])),
        }
        for column, metric in (
            ("cache_hits", 'sis4_cache_operations_total{outcome="hit"}'),
            ("cache_misses", 'sis4_cache_operations_total{outcome="miss"}'),
            ("cache_errors", 'sis4_cache_operations_total{outcome="error"}'),
            ("pool_waits", "sis3_db_pool_wait_total"),
            ("pool_wait_seconds", "sis3_db_pool_wait_seconds_total"),
            ("api_cpu_seconds", "process_cpu_seconds_total"),
        ):
            row[column] = round(counter_total(trace["after"], metric) -
                                counter_total(trace["before"], metric), 3)
        rows.append(row)
    with (out / "summary.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=int, default=1200)
    parser.add_argument("--seconds", type=int, default=85)
    parser.add_argument("--vus", type=int, default=192)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--pilot", action="store_true")
    parser.add_argument("--summarize", action="store_true", help="regenerate the CSV from saved traces")
    args = parser.parse_args()
    if min(args.rate, args.seconds, args.vus) <= 0:
        parser.error("rate, seconds, and vus must be positive")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if args.summarize:
        write_summary(out)
        return
    sql((ROOT / "scripts/sis4-seed.sql").read_text())
    try:
        fixed_one()
        if args.pilot:
            reset_benchmark_writes()
            set_cache(True)
            trial(out, "pilot", args.rate, args.seconds, args.vus)
            return
        reset_benchmark_writes()
        set_cache(False)
        trial(out, "warm-uncached", 40, 6, 8, record=False)
        trial(out, "one-uncached", args.rate, args.seconds, args.vus)
        reset_benchmark_writes()
        set_cache(True)
        trial(out, "warm-cached", 40, 6, 8, record=False)
        trial(out, "one-cached", args.rate, args.seconds, args.vus)
        reset_benchmark_writes()
        kube("rollout", "restart", "deployment/api")
        kube("rollout", "status", "deployment/api", "--timeout=180s")
        trial(out, "warm-autoscaled", 40, 6, 8, record=False)
        kube("apply", "-f", HPA)
        trial(out, "autoscaled", args.rate, args.seconds, args.vus)
        write_summary(out)
    finally:
        try:
            set_cache(True)
        finally:
            kube("apply", "-f", HPA)


if __name__ == "__main__":
    main()
