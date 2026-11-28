#!/usr/bin/env python3
"""Measure one SIS3 change at a time using disposable PostgreSQL clones."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.request

from sis3_common import (PSQL, ROOT, clone_database, drop_clone, lab_environment,
                         sql, start_server, stop_server, verify_growth)

SEED = "sis3_seed_v1"
# Each stage starts from the tuple query and the same logical seed.
STAGES = {
    "expiry-index": (("expiry-candidates", 1), ("create", 16)),
    "ready-index": (("owner-deep", 16), ("complete", 16)),
    "pool": (("mix", 16), ("mix", 64)),
    "partition": (("like-probe", 1), ("like-insert", 16)),
    "replica": (("owner-deep", 16), ("mix", 16)),
}
DDL = {"expiry-index": "expiry-index.sql", "ready-index": "ready-index.sql",
       "partition": "partition-likes.sql"}
REPLICA_URL = "postgres://sis3:sis3_local_password@127.0.0.1:15433/{}?sslmode=disable"


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def execute_file(path, database):
    command = PSQL[:-1] + ["-X", "-qAt", "-f", "-"]
    command[command.index("-d") + 1] = database
    result = subprocess.run(command, input=path.read_text(), capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout


def catalog(database):
    """Count physical storage in leaf partitions as well as ordinary tables."""
    return json.loads(sql("""SELECT json_build_object(
      'indexes',(SELECT json_agg(json_build_object('name',indexname,'definition',indexdef,
                   'bytes',pg_relation_size((quote_ident(schemaname)||'.'||quote_ident(indexname))::regclass))
                   ORDER BY indexname) FROM pg_indexes WHERE schemaname='public'),
      'relations',(SELECT json_agg(json_build_object('name',c.relname,'kind',c.relkind,
                     'heap_bytes',pg_table_size(c.oid),'index_bytes',pg_indexes_size(c.oid))
                     ORDER BY c.relname) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                     WHERE n.nspname='public' AND c.relkind IN ('r','p')),
      'migrations',(SELECT json_agg(json_build_array(version,checksum) ORDER BY version) FROM schema_migrations),
      'partitions',(SELECT json_agg(json_build_object('name',c.relname,'bound',pg_get_expr(c.relpartbound,c.oid),
                    'estimated_rows',c.reltuples) ORDER BY c.relname)
                    FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid WHERE i.inhparent='likes'::regclass))""",
                          database))


def state(database):
    return json.loads(sql("""SELECT json_build_object(
       'manifest',(SELECT manifest FROM lab_dataset),
       'users',(SELECT count(*) FROM users),'images',(SELECT count(*) FROM images),
       'ready',(SELECT count(*) FROM images WHERE status='READY'),
       'likes',(SELECT count(*) FROM likes),'comments',(SELECT count(*) FROM comments),
       'shares',(SELECT count(*) FROM share_links),'replays',(SELECT count(*) FROM idempotency),
       'likes_counter_sum',(SELECT sum(likes_count) FROM images))""", database))


def replication_state():
    return json.loads(sql("""SELECT json_build_object(
       'server_version',current_setting('server_version'),
       'synchronous_standby_names',current_setting('synchronous_standby_names'),
       'connections',(SELECT coalesce(json_agg(json_build_object('name',application_name,
           'state',state,'sync_state',sync_state,'sent_lsn',sent_lsn,'replay_lsn',replay_lsn)),
           '[]'::json) FROM pg_stat_replication))"""))


def wait_for_standby(database):
    lsn = sql("SELECT pg_current_wal_flush_lsn()")
    command = PSQL.copy()
    command[command.index("-d") + 1] = database
    command.insert(4, "-f")
    command.insert(5, "compose.replica.yaml")
    command[command.index("postgres", command.index("-T"))] = "postgres-replica"
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        probe = subprocess.run(command + [
            f"SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn"
        ], capture_output=True, text=True, timeout=5)
        if probe.returncode == 0 and probe.stdout.strip() == "t":
            return
        time.sleep(.5)
    raise RuntimeError(f"replica did not catch up to {lsn} for {database}")


def metrics():
    with urllib.request.urlopen("http://127.0.0.1:19095/metrics", timeout=5) as response:
        return response.read().decode()


def replica_counts(body):
    counters = {"replica_lists": 0, "replica_fallbacks": 0}
    for line in body.splitlines():
        for name in counters:
            metric = "sis3_" + name + "_total "
            if line.startswith(metric):
                counters[name] = int(float(line[len(metric):]))
    return counters


def container_settings(replica):
    command = ["docker", "compose", "-f", "compose.postgres.yaml"]
    if replica:
        command += ["-f", "compose.replica.yaml"]
    services = ["postgres", "postgres-replica"] if replica else ["postgres"]
    limits = {}
    for service in services:
        container = subprocess.check_output(command + ["ps", "-q", service], text=True).strip()
        data = subprocess.check_output(["docker", "inspect", "--format",
            '{"image":"{{.Image}}","cpu_nanos":{{.HostConfig.NanoCpus}},"memory_bytes":{{.HostConfig.Memory}}}',
            container], text=True)
        limits[service] = json.loads(data)
    return limits


def variant_config(stage):
    if stage == "pool":
        return [(f"pool-{size}", size) for size in (1, 5, 20, 100)]
    if stage == "replica":
        return [("primary", 5), ("replica", 5)]
    return [("before", 1), ("after", 1)]


def prepare_treatment(stage, seed_state, out):
    script = ROOT / "sis3/sql" / DDL[stage]
    database = clone_database(SEED, "treatment")
    try:
        started = time.monotonic()
        (out / "ddl.log").write_text(execute_file(script, database))
        ddl_seconds = time.monotonic() - started
        if stage == "partition":
            sql("VACUUM (ANALYZE) likes", database)
        if state(database) != seed_state:
            raise RuntimeError("DDL changed workload row counts or counters")
        write_json(out / "setup.json", {"ddl_file": str(script.relative_to(ROOT)),
                   "ddl_sha256": hashlib.sha256(script.read_bytes()).hexdigest(),
                   "ddl_seconds": ddl_seconds})
        return database
    except BaseException:
        drop_clone(database)
        raise


def collect_plans(stage, variants, templates, out, tools):
    for variant, _ in variants:
        folder = out / "plans" / variant
        folder.mkdir(parents=True)
        database = clone_database(templates[variant], f"plans_{variant}")
        try:
            write_json(folder / "catalog.json", catalog(database))
            subprocess.run([str(tools / "dblab"), "-action", "plans", "-out", str(folder)],
                           env=lab_environment(database), check=True)
            fixture = ROOT / "sis3/sql" / f"{stage.replace('-index', '')}-write-plan.sql"
            if fixture.exists():
                (folder / "write-plan.json").write_text(execute_file(fixture, database))
        finally:
            drop_clone(database)


def run_trial(stage, profile, concurrency, variant, pool, repeat, database, folder, args, tools):
    env = lab_environment(database)
    if stage == "replica":
        wait_for_standby(database)
        if variant == "replica":
            env["REPLICA_DATABASE_URL"] = REPLICA_URL.format(database)
    process, log = start_server(env, folder, pool, tools / "server")
    try:
        subprocess.run([str(tools / "dbbench"), "-workload", profile, "-concurrency", str(concurrency),
                        "-warmup", args.warmup, "-duration", args.duration, "-pool", str(pool),
                        "-run-id", folder.name, "-out", str(folder / "result.json")],
                       env=env, check=True)
        record = json.loads((folder / "result.json").read_text())
        verify_growth(record, pool)
        if record["summary"]["errors"] or record["sampling_errors"]:
            raise RuntimeError("trial did not pass request and metric checks")
        if stage == "replica":
            body = metrics()
            (folder / "metrics.txt").write_text(body)
            routing = replica_counts(body)
            if variant == "replica":
                total_lists = sum(record[phase].get("ListUserImages", {}).get("requests", 0)
                                  for phase in ("operations", "warmup_operations"))
                if not routing["replica_lists"] or sum(routing.values()) != total_lists:
                    raise RuntimeError("replica routing counters do not account for the completed lists")
            record["routing_including_warmup"] = routing
        record.update(variant=variant, repeat=repeat, configured_pool=pool)
        write_json(folder / "result.json", record)
    finally:
        stop_server(process, log)


def run(args):
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    stage = args.stage
    variants = variant_config(stage)
    templates = {variant: SEED for variant, _ in variants}
    seed_state = state(SEED)
    write_json(out / "dataset.json", seed_state)
    versions = replication_state()
    if stage == "replica":
        if not any(r["state"] == "streaming" and r["sync_state"] == "async" for r in versions["connections"]):
            raise RuntimeError("start the async replica for the replica experiment")
    elif versions["connections"]:
        raise RuntimeError("stop replica streaming before the single-primary experiments")
    resources = container_settings(stage == "replica")
    started = time.time()
    treatment = None
    try:
        if stage in DDL:
            treatment = prepare_treatment(stage, seed_state, out)
            templates["after"] = treatment
        (ROOT / ".tools").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="sis3-tune-", dir=ROOT / ".tools") as build_dir:
            tools = Path(build_dir)
            subprocess.run(["go", "build", "-trimpath", "-o", str(tools) + "/",
                           "./cmd/server", "./cmd/dbbench", "./cmd/dblab"], check=True)
            if stage in DDL:
                collect_plans(stage, variants, templates, out, tools)
            manifest = {"stage": stage, "warmup": args.warmup, "duration": args.duration,
                        "repetitions": args.repetitions, "profiles": STAGES[stage],
                        "variants": variants, "replication": versions, "resources": resources,
                        "started_unix": started, "transport": "gRPC or direct SQL probe",
                        "attempts": 1, "timeout_ms": 2000, "closed_loop": True,
                        "go": subprocess.check_output(["go", "version"], text=True).strip(),
                        "server_sha256": hashlib.sha256((tools / "server").read_bytes()).hexdigest(),
                        "client_sha256": hashlib.sha256((tools / "dbbench").read_bytes()).hexdigest()}
            write_json(out / "experiment.json", manifest)
            sequence = 0
            for repeat in range(1, args.repetitions + 1):
                for profile, concurrency in STAGES[stage]:
                    order = variants if repeat % 2 else list(reversed(variants))
                    for variant, pool in order:
                        sequence += 1
                        folder = out / "trials" / f"r{repeat}-{profile}-c{concurrency}-{variant}"
                        folder.mkdir(parents=True)
                        print(f"{stage} [{sequence}/{len(STAGES[stage])*len(variants)*args.repetitions}] {folder.name}", flush=True)
                        database = clone_database(templates[variant], sequence)
                        try:
                            run_trial(stage, profile, concurrency, variant, pool, repeat, database, folder, args, tools)
                        finally:
                            drop_clone(database)
            if state(SEED) != seed_state:
                raise RuntimeError("seed database changed during experiment")
            manifest.update(completed_trials=sequence, finished_unix=time.time())
            write_json(out / "experiment.json", manifest)
    finally:
        if treatment is not None:
            drop_clone(treatment)
    subprocess.run(["python3", "scripts/sis3-tune-report.py", str(out)], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=STAGES)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--warmup", default="5s")
    parser.add_argument("--duration", default="12s")
    parser.add_argument("--repetitions", type=int, default=3)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("at least one repetition is required")
    os.chdir(ROOT)
    if args.out is None:
        name = "replica-routing" if args.stage == "replica" else args.stage
        args.out = Path("sis3/results") / name
    run(args)


if __name__ == "__main__":
    main()
