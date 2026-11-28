#!/usr/bin/env python3
"""Verify replica routing, primary read-your-writes, and WAL catch-up."""

import argparse
import json
from pathlib import Path
import os
import subprocess
import tempfile
import time
from urllib.request import Request, urlopen

from sis3_common import ROOT, lab_environment, sql, start_server, stop_server


def replica_sql(statement, database="postgres"):
    return subprocess.check_output(
        ["docker", "compose", "-f", "compose.postgres.yaml", "-f", "compose.replica.yaml",
         "exec", "-T", "postgres-replica", "psql", "-U", "sis3", "-d", database,
         "-v", "ON_ERROR_STOP=1", "-Atc", statement],
        text=True,
    ).strip()


def request(path, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = Request("http://127.0.0.1:18080" + path, data=data, method=method,
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=3) as response:
        return json.load(response)


def metrics():
    with urlopen("http://127.0.0.1:19095/metrics", timeout=3) as response:
        lines = response.read().decode().splitlines()
    values = {}
    for line in lines:
        if line.startswith("sis3_replica_"):
            key, value = line.split()
            values[key.removeprefix("sis3_replica_")] = float(value)
    return values


def wait_for(condition, description):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.2)
    raise RuntimeError("timed out waiting for " + description)


def require(condition, description):
    if not condition:
        raise RuntimeError(description)


def list_caption(owner):
    page = request(f"/v1/users/{owner}/images")
    return page["items"][0]["caption"]


def run(out, binary, trial):
    database = f"sis3_replica_demo_{os.getpid()}"
    env = lab_environment(database)
    env["REPLICA_DATABASE_URL"] = env["DATABASE_URL"].replace(":15432/", ":15433/")
    sql(f'CREATE DATABASE "{database}"')
    process = None
    log = None
    try:
        process, log = start_server(env, trial, 2, binary)
        wait_for(lambda: metrics()["ready"] == 1, "the application to admit replica reads")
        owner = request("/v1/users", "POST", {"username": "replica-demo"})["user"]["user_id"]
        image = request("/v1/images", "POST", {
            "owner_id": owner, "idempotency_key": "replica-demo-create",
            "caption": "original", "object_key": "placeholder/demo.png",
        })["image"]["image_id"]
        request(f"/v1/images/{image}/complete", "POST", {})
        image_literal = "'" + image.replace("'", "''") + "'"
        wait_for(lambda: replica_sql(
            f"SELECT status FROM images WHERE image_id = {image_literal}", database
        ) == "READY", "the initial image to reach the standby")

        before = metrics()
        require(list_caption(owner) == "original", "initial image caption differs")
        first = metrics()
        require(first["lists_total"] == before["lists_total"] + 1,
                "the eligible list did not use the standby")
        replica_sql("SELECT pg_wal_replay_pause()")
        try:
            wait_for(lambda: replica_sql("SELECT pg_get_wal_replay_pause_state()") == "paused",
                     "WAL replay to pause")
            patch = {"caption": "updated", "idempotency_key": "replica-demo-update"}
            changed = request(f"/v1/images/{image}", "PATCH", patch)
            require(changed["image"]["caption"] == "updated", "write did not take effect")
            write_lsn = sql("SELECT pg_current_wal_flush_lsn()", database)
            replica_caption = replica_sql(
                f"SELECT caption FROM images WHERE image_id = {image_literal}", database
            )
            primary_caption = request(f"/v1/images/{image}")["image"]["caption"]
            replay = request(f"/v1/images/{image}", "PATCH", patch)
            require(replica_caption == "original", "paused standby unexpectedly has the new caption")
            require(primary_caption == "updated", "GetImage missed the committed update")
            require(replay == changed, "idempotency replay differed behind a paused standby")
            wait_for(lambda: metrics()["ready"] == 0, "the pause to disable replica reads")
            paused = metrics()
            require(list_caption(owner) == "updated", "list did not fall back to the primary")
            fallback = metrics()
            require(fallback["fallbacks_total"] == paused["fallbacks_total"] + 1,
                    "fallback counter did not advance")
        finally:
            replica_sql("SELECT pg_wal_replay_resume()")

        wait_for(lambda: replica_sql(
            f"SELECT pg_last_wal_replay_lsn() >= '{write_lsn}'::pg_lsn"
        ) == "t", "the standby to replay the update")
        wait_for(lambda: metrics()["ready"] == 1, "the application to resume replica reads")
        require(list_caption(owner) == "updated", "the caught-up replica missed the update")
        caught_up = metrics()
        require(caught_up["lists_total"] == fallback["lists_total"] + 1,
                "the recovered list did not reach the standby")

        topology = json.loads(sql("""
            SELECT row_to_json(r) FROM (
                SELECT application_name, state, sync_state
                FROM pg_stat_replication WHERE application_name = 'sis3_replica'
            ) AS r
        """))
        require(topology["sync_state"] == "async" and topology["state"] == "streaming",
                "the standby is not streaming asynchronously")
        evidence = {
            "topology": topology,
            "initial_standby_list": first,
            "paused": {
                "standby_sql_caption": replica_caption,
                "primary_get_caption": primary_caption,
                "idempotent_replay_matches": replay == changed,
                "metrics_after_primary_fallback": fallback,
            },
            "caught_up": {
                "primary_write_lsn": write_lsn,
                "standby_replay_lsn": replica_sql("SELECT pg_last_wal_replay_lsn()"),
                "metrics_after_replica_list": caught_up,
            },
        }
        out.mkdir(parents=True, exist_ok=True)
        (out / "validation.json").write_text(json.dumps(evidence, indent=2) + "\n")
        print(f"Replica lag, primary fallback, and catch-up verified in {out / 'validation.json'}")
    finally:
        if process is not None:
            stop_server(process, log)
        sql(f'DROP DATABASE "{database}" WITH (FORCE)')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("sis3/results/replica"))
    args = parser.parse_args()
    os.chdir(ROOT)
    work = ROOT / ".tools"
    work.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="replica-check-", dir=work) as tmp:
        trial = Path(tmp)
        binary = trial / "server"
        subprocess.run(["go", "build", "-o", str(binary), "./cmd/server"], check=True)
        run(args.out.resolve(), binary, trial)


if __name__ == "__main__":
    main()
