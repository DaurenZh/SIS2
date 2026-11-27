#!/usr/bin/env python3
"""Run SIS3 against fresh copies of the dedicated, immutable seed database.

SQL runs through the local Compose PostgreSQL service. The Go server and client
remain separate host processes. Only databases created by this invocation are
dropped; the template and application database are preserved.
"""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import signal
import subprocess
import time

from sis3_common import ROOT, sql, lab_environment, clone_database, drop_clone, start_server, stop_server, verify_growth


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=["seed", "plans", "bench", "all"], default="all")
    parser.add_argument("--template", default="sis3_seed_v1")
    parser.add_argument("--out", type=Path, default=Path("sis3/results/baseline"))
    parser.add_argument("--smoke", action="store_true", help="one-second diagnostic trials, never baseline measurements")
    args = parser.parse_args()
    os.chdir(ROOT)
    if not re.fullmatch(r"sis3_[a-z0-9_]{1,45}", args.template):
        parser.error("template must be a dedicated sis3_ database name")
    if args.smoke and args.out == Path("sis3/results/baseline"):
        parser.error("smoke runs require a separate --out directory")
    # Preserve the saved baseline after the working application is tuned.
    baseline_record = ROOT / "sis3/results/baseline/experiment.json"
    if args.phase != "seed" and baseline_record.exists():
        expected = json.loads(baseline_record.read_text())["source_sha256"]["internal/query/images.go"]
        actual = hashlib.sha256((ROOT / "internal/query/images.go").read_bytes()).hexdigest()
        if actual != expected:
            raise RuntimeError("baseline SQL changed; use the archived baseline source, or run make sis3-cursor")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = lab_environment(args.template)
    subprocess.run(["go", "build", "-o", ".tools/bin/", "./cmd/server", "./cmd/dblab", "./cmd/dbbench"], check=True, env=env)
    if args.phase in ("seed", "all"):
        exists = sql(f"SELECT 1 FROM pg_database WHERE datname='{args.template}'")
        if not exists:
            sql(f'CREATE DATABASE "{args.template}"')
            subprocess.run([".tools/bin/dblab", "-action", "seed", "-out", str(out)], check=True, env=env)
        # Reuse only a completed, verified seed; never reset an existing DB.
        subprocess.run([".tools/bin/dblab", "-action", "inspect", "-out", str(out)], check=True, env=env)
    if args.phase in ("plans", "all"):
        clone = clone_database(args.template, "plans")
        try:
            subprocess.run([".tools/bin/dblab", "-action", "plans", "-out", str(out)], check=True, env=lab_environment(clone))
        finally:
            drop_clone(clone)
    if args.phase not in ("bench", "all"):
        return
    if list((ROOT / "internal/database/migrations").glob("*.sql")) != [ROOT / "internal/database/migrations/001_baseline.sql"]:
        raise RuntimeError("baseline runner requires only migration 001; do not accidentally benchmark tuning migrations")
    if (out / "experiment.json").exists():
        raise RuntimeError("experiment output already exists; use a new --out directory to preserve results")
    duration, warmup, repetitions = ("1s", "200ms", 1) if args.smoke else ("30s", "10s", 3)
    core = ["get", "owner-first", "owner-deep", "mix"]
    matrix = [(p, c) for p in core for c in [1, 16, 64]]
    matrix += [("like-insert", 16), ("like-hot-duplicate", 16), ("expiry-candidates", 1), ("like-probe", 1)]
    if args.smoke:
        matrix = [(p, 4) for p in core + ["like-insert", "like-hot-duplicate"]] + [("expiry-candidates", 1), ("like-probe", 1)]
    source_files = [p for base in ["internal", "cmd"] for p in (ROOT / base).rglob("*.go") if not p.name.endswith("_test.go")]
    source_files += list((ROOT / "internal/database/migrations").glob("*.sql"))
    source_files += [ROOT / name for name in ["scripts/sis3-baseline.py", "scripts/sis3-report.py", "scripts/sis3_common.py", "sis3/workload.json", "compose.postgres.yaml", "go.mod", "go.sum"]]
    container = subprocess.check_output(["docker", "compose", "-f", "compose.postgres.yaml", "ps", "-q", "postgres"], text=True).strip()
    container_limits = json.loads(subprocess.check_output(["docker", "inspect", "--format",
        '{"nano_cpus":{{.HostConfig.NanoCpus}},"memory_bytes":{{.HostConfig.Memory}},"image":"{{.Image}}"}', container], text=True))
    manifest = {
        "stage": "diagnostic-smoke" if args.smoke else "baseline", "template": args.template,
        "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "warmup": warmup, "duration": duration, "repetitions": repetitions,
        "matrix": matrix, "pool_max_open": 1, "pool_max_idle": 1, "attempts": 1,
        "timeout": "2s", "load_model": "closed-loop; no fixed offered RPS; in-flight calls drain",
        "transport": "cleartext loopback gRPC; separate server/client processes; GOMAXPROCS=2 each",
        "cache": "no Redis/application cache; ten-second workload warmup; OS/PG caches not flushed",
        "isolation": "fresh FILE_COPY template clone per trial; clone checkpoints outside timed window",
        "monitoring": "server Prometheus enabled consistently; pool metrics sampled once per second",
        "limits": "PostgreSQL container: 2 CPUs, 2 GiB; primary only",
        "machine": platform.platform(), "processor": subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip(),
        "host_memory_bytes": int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True).strip()),
        "postgres_container": container_limits,
        "go": subprocess.check_output(["go", "version"], text=True).strip(),
        "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "source_sha256": {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(source_files)},
    }
    (out / "experiment.json").write_text(json.dumps(manifest, indent=2) + "\n")
    trials = out / "trials"
    trials.mkdir(exist_ok=True)
    sequence = 0
    for repeat in range(1, repetitions + 1):
        order = matrix if repeat % 2 else list(reversed(matrix))
        for profile, concurrency in order:
            sequence += 1
            name = f"r{repeat}-{profile}-c{concurrency}"
            folder = trials / name
            folder.mkdir()
            print(f"[{sequence}/{len(matrix)*repetitions}] {name}: cloning seed", flush=True)
            clone = clone_database(args.template, sequence)
            process = log = None
            try:
                trial_env = lab_environment(clone)
                process, log = start_server(trial_env, folder, 1)
                subprocess.run([".tools/bin/dbbench", "-workload", profile, "-concurrency", str(concurrency),
                                "-warmup", warmup, "-duration", duration, "-run-id", name,
                                "-out", str(folder / "result.json")], env=trial_env, check=True)
                record = json.loads((folder / "result.json").read_text())
                verify_growth(record)
                record["repeat"] = repeat
                (folder / "result.json").write_text(json.dumps(record, indent=2) + "\n")
            finally:
                try:
                    if process is not None:
                        stop_server(process, log)
                finally:
                    drop_clone(clone)
    manifest["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    manifest["completed_trials"] = sequence
    (out / "experiment.json").write_text(json.dumps(manifest, indent=2) + "\n")
    subprocess.run(["python3", "scripts/sis3-report.py", str(out)], check=True)


if __name__ == "__main__":
    main()
