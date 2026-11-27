#!/usr/bin/env python3
"""Paired predicate-only experiment using the frozen baseline and current SQL."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

from sis3_common import (ROOT, clone_database, drop_clone, lab_environment,
                         sql, start_server, stop_server, verify_growth)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def frozen_source(destination):
    baseline = ROOT / "sis3/results/baseline"
    expected = json.loads((baseline / "source-snapshot.json").read_text())
    with tarfile.open(baseline / "source.tar.gz", "r:gz") as archive:
        for name, checksum in expected.items():
            path = Path(name)
            if path.is_absolute() or ".." in path.parts:
                raise RuntimeError("invalid archived path")
            member = archive.getmember(name)
            if not member.isfile():
                raise RuntimeError("source archive must contain ordinary files")
            data = archive.extractfile(member).read()
            if hashlib.sha256(data).hexdigest() != checksum:
                raise RuntimeError(f"corrupt source snapshot: {name}")
            target = destination / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)


def verify_production_change(frozen):
    before = json.loads((ROOT / "sis3/results/baseline/experiment.json").read_text())["source_sha256"]
    current_paths = {str(p.relative_to(ROOT)) for base in ["internal", "cmd"] for p in (ROOT / base).rglob("*.go") if not p.name.endswith("_test.go")}
    current_paths.update(str(p.relative_to(ROOT)) for p in (ROOT / "internal/database/migrations").glob("*.sql"))
    expected_paths = {name for name in before if name.endswith((".go", ".sql"))}
    if current_paths != expected_paths:
        raise RuntimeError("production Go files or migrations were added/removed")
    changed = []
    for name, checksum in before.items():
        if name.endswith(".go") or name in ("go.mod", "go.sum", "compose.postgres.yaml") or name.endswith(".sql"):
            if digest(ROOT / name) != checksum:
                changed.append(name)
    if changed != ["internal/query/images.go"]:
        raise RuntimeError(f"predicate-only experiment has other production changes: {changed}")
    # Ignore explanatory comments, then require exactly the intended SQL edit.
    def code(path):
        return "\n".join(line for line in path.read_text().splitlines() if line.strip() and not line.lstrip().startswith("//"))
    old = code(frozen / "internal/query/images.go")
    expected = old.replace("(created_at < $2 OR (created_at = $2 AND image_id < $3))", "(created_at, image_id) < ($2, $3)")
    if code(ROOT / "internal/query/images.go") != expected or old == expected:
        raise RuntimeError("current SQL is not exactly the expected tuple-predicate rewrite")
    return changed


def schema_snapshot(database):
    # Capture after application startup too: startup applies pending migrations.
    query = """SELECT json_build_object(
      'migrations',(SELECT json_agg(json_build_array(version,checksum) ORDER BY version) FROM schema_migrations),
      'columns',(SELECT json_agg(json_build_array(table_name,column_name,data_type,is_nullable,character_maximum_length,column_default) ORDER BY table_name,ordinal_position)
                 FROM information_schema.columns WHERE table_schema='public'),
      'constraints',(SELECT json_agg(json_build_array(c.relname,k.conname,pg_get_constraintdef(k.oid)) ORDER BY c.relname,k.conname)
                     FROM pg_constraint k JOIN pg_class c ON c.oid=k.conrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'),
      'indexes',(SELECT json_agg(json_build_array(indexname,indexdef) ORDER BY indexname) FROM pg_indexes WHERE schemaname='public'))"""
    return json.loads(sql(query, database))


def schema_digest(schema):
    return hashlib.sha256(json.dumps(schema, sort_keys=True).encode()).hexdigest()


def run(out, smoke):
    if (out / "experiment.json").exists():
        raise RuntimeError("experiment already exists; use a new --out directory")
    out.mkdir(parents=True, exist_ok=True)
    template = "sis3_seed_v1"
    env = lab_environment(template)
    env["GOWORK"] = "off"
    build_flags = ["-trimpath", "-buildvcs=false"]
    with tempfile.TemporaryDirectory(prefix="cursor-", dir=ROOT / ".tools") as work:
        work = Path(work)
        old_source = work / "baseline-source"
        frozen_source(old_source)
        changed = verify_production_change(old_source)
        binaries = {}
        tools = {}
        for variant, source in [("baseline", old_source), ("tuple", ROOT)]:
            binary_dir = work / variant
            binary_dir.mkdir()
            subprocess.run(["go", "build", *build_flags, "-o", str(binary_dir) + "/", "./cmd/server", "./cmd/dblab"], cwd=source, env=env, check=True)
            binaries[variant] = binary_dir / "server"
            tools[variant] = binary_dir / "dblab"
        client = work / "dbbench"
        subprocess.run(["go", "build", *build_flags, "-o", str(client), "./cmd/dbbench"], env=env, check=True)
        seed_schema = schema_snapshot(template)
        fingerprint = schema_digest(seed_schema)
        save(out / "schema.json", seed_schema)
        seed_manifest = json.loads(sql("SELECT manifest FROM lab_dataset", template))
        save(out / "dataset.json", seed_manifest)
        plans = out / "plans"
        for variant in ("baseline", "tuple"):
            clone = clone_database(template, "plan_" + variant)
            try:
                clone_env = lab_environment(clone)
                destination = plans / variant
                subprocess.run([str(tools[variant]), "-action", "inspect", "-out", str(destination)], env=clone_env, check=True)
                subprocess.run([str(tools[variant]), "-action", "plans", "-out", str(destination)], env=clone_env, check=True)
                if schema_digest(schema_snapshot(clone)) != fingerprint:
                    raise RuntimeError("plan capture changed the schema/indexes")
            finally:
                drop_clone(clone)
        before_targets = json.loads((plans / "baseline/targets.json").read_text())
        after_targets = json.loads((plans / "tuple/targets.json").read_text())
        if before_targets != after_targets:
            raise RuntimeError("before/after cursor targets differ")
        durations = ("200ms", "1s", 1) if smoke else ("10s", "30s", 3)
        warmup, duration, repetitions = durations
        matrix = [("owner-deep", 1), ("owner-deep", 16), ("owner-deep", 64), ("get", 16)]
        container = subprocess.check_output(["docker", "compose", "-f", "compose.postgres.yaml", "ps", "-q", "postgres"], text=True).strip()
        limits = json.loads(subprocess.check_output(["docker", "inspect", "--format", '{"nano_cpus":{{.HostConfig.NanoCpus}},"memory_bytes":{{.HostConfig.Memory}},"image":"{{.Image}}"}', container], text=True))
        original = json.loads((ROOT / "sis3/results/baseline/experiment.json").read_text())
        if limits != original["postgres_container"]:
            raise RuntimeError("PostgreSQL resources/image differ from the saved baseline")
        source_files = [p for base in ["internal", "cmd"] for p in (ROOT / base).rglob("*.go") if not p.name.endswith("_test.go")]
        source_files += [ROOT / n for n in ["go.mod", "go.sum", "compose.postgres.yaml", "scripts/sis3-cursor.py", "scripts/sis3-cursor-report.py", "scripts/sis3_common.py"]]
        manifest = {
            "stage": "cursor-predicate-smoke" if smoke else "cursor-predicate",
            "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "template": template, "matrix": matrix, "variants": ["baseline", "tuple"],
            "warmup": warmup, "duration": duration, "repetitions": repetitions,
            "pair_order": "baseline/tuple, tuple/baseline, baseline/tuple",
            "one_production_change_verified": True, "production_changes": changed,
            "schema_sha256": fingerprint,
            "seed_manifest_sha256": hashlib.sha256(json.dumps(seed_manifest, sort_keys=True).encode()).hexdigest(),
            "server_binary_sha256": {v: digest(p) for v, p in binaries.items()},
            "dblab_binary_sha256": {v: digest(p) for v, p in tools.items()},
            "client_binary_sha256": digest(client), "go": subprocess.check_output(["go", "version"], text=True).strip(),
            "build_flags": build_flags, "postgres_container": limits,
            "pool_max_open": 1, "pool_max_idle": 1, "attempts": 1, "timeout": "2s",
            "transport": "same gRPC client binary; cleartext loopback; separate processes; GOMAXPROCS=2 each",
            "isolation": "fresh FILE_COPY seed clone per variant/trial, checkpoint outside timed window",
            "source_sha256": {str(p.relative_to(ROOT)): digest(p) for p in sorted(source_files)},
        }
        save(out / "experiment.json", manifest)
        trials = out / "trials"
        trials.mkdir()
        sequence = 0
        for repeat in range(1, repetitions + 1):
            order = ("baseline", "tuple") if repeat % 2 else ("tuple", "baseline")
            for profile, concurrency in matrix:
                for variant in order:
                    sequence += 1
                    name = f"r{repeat}-{profile}-c{concurrency}-{variant}"
                    folder = trials / name
                    folder.mkdir()
                    print(f"[{sequence}/{len(matrix)*repetitions*2}] {name}", flush=True)
                    clone = clone_database(template, sequence)
                    process = log = None
                    try:
                        trial_env = lab_environment(clone)
                        process, log = start_server(trial_env, folder, 1, binaries[variant])
                        schema = schema_snapshot(clone)
                        if schema_digest(schema) != fingerprint:
                            raise RuntimeError("startup changed schema/indexes in a predicate-only trial")
                        save(folder / "schema.json", schema)
                        subprocess.run([str(client), "-workload", profile, "-concurrency", str(concurrency), "-warmup", warmup, "-duration", duration, "-run-id", name, "-out", str(folder / "result.json")], env=trial_env, check=True)
                        record = json.loads((folder / "result.json").read_text())
                        verify_growth(record)
                        if record["summary"]["errors"] or record["sampling_errors"]:
                            raise RuntimeError("trial had errors or lost pool samples")
                        record.update(variant=variant, repeat=repeat, schema_sha256=fingerprint)
                        save(folder / "result.json", record)
                    finally:
                        try:
                            if process is not None:
                                stop_server(process, log)
                        finally:
                            drop_clone(clone)
        for name, checksum in manifest["source_sha256"].items():
            if digest(ROOT / name) != checksum:
                raise RuntimeError("measured source changed during experiment: " + name)
        if schema_digest(schema_snapshot(template)) != fingerprint:
            raise RuntimeError("seed schema/indexes changed")
        if json.loads(sql("SELECT manifest FROM lab_dataset", template)) != seed_manifest:
            raise RuntimeError("seed manifest changed")
        manifest["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        manifest["completed_trials"] = sequence
        save(out / "experiment.json", manifest)
        subprocess.run(["python3", "scripts/sis3-cursor-report.py", str(out)], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("sis3/results/cursor-predicate"))
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    os.chdir(ROOT)
    if args.smoke and args.out == Path("sis3/results/cursor-predicate"):
        parser.error("smoke requires a separate --out directory")
    run(args.out.resolve(), args.smoke)


if __name__ == "__main__":
    main()
