"""Shared process/database controls for SIS3 experiments."""
import os
from pathlib import Path
import signal
import subprocess
import time

ROOT = Path(__file__).resolve().parent.parent
PSQL = ["docker", "compose", "-f", "compose.postgres.yaml", "exec", "-T",
        "postgres", "psql", "-U", "sis3", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-Atc"]


def sql(statement, database="postgres"):
    command = PSQL.copy()
    command[command.index("-d") + 1] = database
    return subprocess.run(command + [statement], check=True, capture_output=True, text=True).stdout.strip()


def lab_environment(database):
    env = os.environ.copy()
    env["SIS3_DATABASE_URL"] = f"postgres://sis3:sis3_local_password@127.0.0.1:15432/{database}?sslmode=disable"
    env["DATABASE_URL"] = env["SIS3_DATABASE_URL"]
    env["GOMAXPROCS"] = "2"
    env.pop("MINIO_ENDPOINT", None)
    env.pop("REPLICA_DATABASE_URL", None)
    return env


def clone_database(template, sequence):
    name = f"sis3_trial_{os.getpid()}_{sequence}"
    # Failure to create must never lead to deleting an existing database.
    sql(f'CREATE DATABASE "{name}" TEMPLATE "{template}" STRATEGY FILE_COPY')
    return name


def drop_clone(name):
    sql(f'DROP DATABASE "{name}" WITH (FORCE)')


def start_server(env, folder, pool, binary=None):
    ready = folder / "ready.pid"
    log = (folder / "server.log").open("w")
    command = [str(binary or ROOT / ".tools/bin/server"), "-grpc-addr", "127.0.0.1:19090",
               "-rest-addr", "127.0.0.1:18080", "-metrics-addr", "127.0.0.1:19095",
               "-db-max-open", str(pool), "-db-max-idle", str(pool),
               "-ready-file", str(ready), "-objects", str(folder / "objects")]
    process = subprocess.Popen(command, env=env, stdout=log, stderr=log)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            log.close()
            raise RuntimeError(f"benchmark server exited: {(folder / 'server.log').read_text()}")
        if ready.exists() and ready.read_text().strip() == str(process.pid):
            return process, log
        time.sleep(.05)
    process.kill()
    process.wait()
    log.close()
    raise RuntimeError("new server did not identify its PID before timeout")


def stop_server(process, log):
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        raise RuntimeError("benchmark server failed graceful shutdown")
    finally:
        log.close()


def verify_growth(record, pool=1):
    counts = {}
    for phase in (record["warmup_operations"], record["operations"]):
        for operation, summary in phase.items():
            counts[operation] = counts.get(operation, 0) + summary["requests"]
    expected = {
        "images": counts.get("CreateImage", 0),
        "comments": counts.get("CreateComment", 0),
        "likes": counts.get("LikeImage", 0) if record["workload"] != "like-hot-duplicate" else 0,
        "share_links": 0,
        "idempotency": counts.get("CreateImage", 0) + counts.get("CreateComment", 0),
    }
    if record["workload"] == "complete":
        expected["ready_images"] = counts.get("CompleteUpload", 0)
    if record["row_growth_including_warmup"] != expected:
        raise RuntimeError(f"unexpected write growth: {record['row_growth_including_warmup']} vs {expected}")
    if record["pool_before"]["limit"] != pool or record["pool_after"]["limit"] != pool:
        raise RuntimeError(f"expected pool limit {pool}")
    if record["retries"] != 0 or record["attempts"] != record["summary"]["requests"]:
        raise RuntimeError("a baseline operation retried")
    record["row_growth_verified"] = True

