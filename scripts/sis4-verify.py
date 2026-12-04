#!/usr/bin/env python3
"""Verify shared caching, Redis fallback, and Kafka recovery in the SIS4 lab."""

import argparse
from contextlib import contextmanager
import datetime
import json
from pathlib import Path
import re
import signal
import struct
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
import zlib


WIDTH, HEIGHT = 32, 16
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


class Cluster:
    def __init__(self, args):
        self.command = ["kubectl", "--kubeconfig", str(args.kubeconfig), "--context", args.context,
                        "--namespace", args.namespace]

    def run(self, *args):
        result = subprocess.run(self.command + list(args), capture_output=True, text=True, timeout=125)
        if result.returncode:
            raise RuntimeError(f"kubectl {' '.join(args[:3])} failed: {result.stderr.strip()}")
        return result.stdout

    def get(self, *args):
        return json.loads(self.run("get", *args, "-o", "json"))

    def pods(self, selector):
        return self.get("pods", "-l", selector)["items"]

    def ready_api_pods(self):
        return sorted(pod["metadata"]["name"] for pod in self.pods("app=sis4-api")
                      if not pod["metadata"].get("deletionTimestamp") and any(
                          condition["type"] == "Ready" and condition["status"] == "True"
                          for condition in pod["status"].get("conditions", [])))

    @contextmanager
    def two_api_pods(self):
        hpa = self.get("hpa/api")
        minimum = hpa["spec"].get("minReplicas", 1)
        change = minimum < 2
        try:
            if change:
                self.run("patch", "hpa/api", "--type=merge", "-p", '{"spec":{"minReplicas":2}}')
            pods = wait_for("two ready API pods", self.ready_api_pods, lambda names: len(names) >= 2)
            yield pods[:2]
        finally:
            if change:
                patch = json.dumps({"spec": {"minReplicas": minimum}})
                self.run("patch", "hpa/api", "--type=merge", "-p", patch)

    @contextmanager
    def outage(self, name):
        deployment = self.get(f"deployment/{name}")
        replicas = deployment["spec"]["replicas"]
        if replicas < 1:
            raise RuntimeError(f"{name} must be running before its outage check")
        if name == "kafka":
            volumes = deployment["spec"]["template"]["spec"].get("volumes", [])
            if not any(vol.get("persistentVolumeClaim", {}).get("claimName") == "kafka-data" for vol in volumes):
                raise RuntimeError("Kafka outage check requires the broker's persistent data volume")
        selector = ",".join(f"{key}={value}" for key, value in deployment["spec"]["selector"]["matchLabels"].items())
        try:
            self.run("scale", f"deployment/{name}", "--replicas=0")
            wait_for(f"{name} pods to stop", lambda: self.pods(selector), lambda pods: not pods)
            yield
        finally:
            self.run("scale", f"deployment/{name}", f"--replicas={replicas}")
            self.run("rollout", "status", f"deployment/{name}", "--timeout=100s")

    @contextmanager
    def forward_api(self, pod):
        with tempfile.NamedTemporaryFile(mode="w+") as log:
            process = subprocess.Popen(self.command + ["port-forward", f"pod/{pod}", ":8080", ":9095",
                                                        "--address=127.0.0.1"], stdout=log, stderr=log)
            try:
                def ports():
                    output = Path(log.name).read_text()
                    if process.poll() is not None:
                        raise RuntimeError(f"port-forward for {pod} exited: {output.strip()}")
                    return {remote: local for local, remote in re.findall(r"Forwarding from 127\.0\.0\.1:(\d+) -> (\d+)", output)}

                local = wait_for(f"ports for {pod}", ports, lambda result: {"8080", "9095"} <= result.keys(), seconds=15)
                yield API(f"http://127.0.0.1:{local['8080']}", f"http://127.0.0.1:{local['9095']}")
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()

    def image_state(self, image_id):
        if not re.fullmatch(r"img-[a-f0-9]{32}", image_id):
            raise RuntimeError("unexpected image ID format")
        query = f"""SELECT json_build_object(
          'status',i.status,'width',i.width,'height',i.height,'processing_error',i.processing_error,
          'publish_attempts',j.publish_attempts,'published_at',j.published_at,'publish_error',j.publish_error,
          'process_attempts',j.process_attempts,'processed_at',j.processed_at)
          FROM images AS i JOIN image_jobs AS j USING (image_id) WHERE i.image_id='{image_id}'"""
        return json.loads(self.run("exec", "deployment/postgres", "--", "psql", "-XqAt",
                                   "-v", "ON_ERROR_STOP=1", "-U", "sis4", "-d", "sis4", "-c", query))


def wait_for(description, fetch, ready, seconds=60):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        last = fetch()
        if ready(last):
            return last
        time.sleep(.25)
    raise RuntimeError(f"timed out waiting for {description}, latest observation {last!r}")


def http(url, method="GET", body=None, headers=None, expected=200):
    request = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            status, payload = response.status, response.read()
    except urllib.error.HTTPError as response:
        status, payload = response.code, response.read()
    if status != expected:
        raise RuntimeError(f"{method} {request.selector} returned HTTP {status}, expected {expected}: {payload!r}")
    return payload


class API:
    def __init__(self, base, metrics):
        self.base = base
        self.metrics = metrics

    def call(self, path, method="GET", data=None, expected=200):
        headers = {"Content-Type": "application/json"} if data is not None else {}
        body = json.dumps(data).encode() if data is not None else None
        return json.loads(http(self.base + path, method, body, headers, expected))

    def upload(self, owner, caption, key, image):
        boundary = uuid.uuid4().hex
        parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode()
                 for name, value in [("owner_id", owner), ("caption", caption)]]
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="image"; filename="verify.png"\r\n'
                     'Content-Type: image/png\r\n\r\n'.encode())
        parts.extend([image, f"\r\n--{boundary}--\r\n".encode()])
        headers = {"Content-Type": f"multipart/form-data; boundary={boundary}", "Idempotency-Key": key}
        result = json.loads(http(self.base + "/v1/images/upload", "POST", b"".join(parts), headers, 202))
        require(result["image"]["status"] == "PROCESSING", "upload must acknowledge a PROCESSING image")
        return result["image"]["image_id"]

    def cache_counters(self):
        text = http(self.metrics + "/metrics").decode()
        values = {outcome: int(float(value)) for outcome, value in re.findall(
            r'^sis4_cache_operations_total\{outcome="([a-z_]+)"\} (\S+)', text, flags=re.M)}
        require({"hit", "miss", "error", "invalidation", "bypass"} <= values.keys(), "API cache metrics unavailable")
        return values


def png():
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    header = struct.pack(">IIBBBBB", WIDTH, HEIGHT, 8, 2, 0, 0, 0)
    pixels = (b"\x00" + b"\x73\xa3\xd2" * WIDTH) * HEIGHT
    return PNG_SIGNATURE + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(pixels)) + chunk(b"IEND", b"")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def processed(cluster, image_id):
    state = wait_for(f"image {image_id} to finish", lambda: cluster.image_state(image_id),
                     lambda row: row["status"] in ("READY", "FAILED") and row["processed_at"] and row["published_at"])
    require(state["status"] == "READY", f"valid image failed: {state}")
    require([state["width"], state["height"]] == [WIDTH, HEIGHT], f"unexpected decoded dimensions: {state}")
    require(state["process_attempts"] == 1, f"expected one decode attempt: {state}")
    return state


def verify(cluster, result):
    tag = "verify-" + uuid.uuid4().hex[:12]
    with cluster.two_api_pods() as (first, second):
        result["api_pods"] = [first, second]
        with cluster.forward_api(first) as a, cluster.forward_api(second) as b:
            owner = a.call("/v1/users", "POST", {"username": tag}, expected=201)["user"]["user_id"]
            image_id = a.upload(owner, "cache original", tag + "-initial", png())
            state = processed(cluster, image_id)
            result["initial_processing"] = {"image_id": image_id, "accepted_status": "PROCESSING", "terminal": state}
            print(f"Worker decoded {image_id} as {state['width']} × {state['height']}", flush=True)
            path = f"/v1/images/{image_id}"

            a_before, b_before = a.cache_counters(), b.cache_counters()
            require(a.call(path)["image"]["status"] == "READY", "first API read did not see READY")
            require(b.call(path)["image"]["caption"] == "cache original", "second API read had wrong metadata")
            a_after, b_after = a.cache_counters(), b.cache_counters()
            require(a_after["miss"] > a_before["miss"] and b_after["hit"] > b_before["hit"],
                    "first pod did not fill a hit for the second pod")
            a.call(path, "PATCH", {"caption": "cache invalidated", "idempotency_key": tag + "-update"})
            require(b.call(path)["image"]["caption"] == "cache invalidated", "other API pod returned stale metadata")
            a_updated, b_updated = a.cache_counters(), b.cache_counters()
            require(a_updated["invalidation"] > a_after["invalidation"] and b_updated["miss"] > b_after["miss"],
                    "write did not invalidate the other pod's shared entry")
            result["shared_cache"] = {"a_initial_miss_delta": a_after["miss"] - a_before["miss"],
                                      "b_shared_hit_delta": b_after["hit"] - b_before["hit"],
                                      "a_invalidation_delta": a_updated["invalidation"] - a_after["invalidation"],
                                      "b_miss_after_invalidation_delta": b_updated["miss"] - b_after["miss"],
                                      "caption_after_write": "cache invalidated"}
            print("The second pod hit the first pod's entry and read the updated caption after invalidation", flush=True)

            with cluster.outage("redis"):
                a.call(path, "PATCH", {"caption": "redis unavailable", "idempotency_key": tag + "-outage-update"})
                require(b.call(path)["image"]["caption"] == "redis unavailable", "fallback read did not see the committed update")
                a_outage, b_outage = a.cache_counters(), b.cache_counters()
                require(a_outage["error"] > a_updated["error"] and b_outage["bypass"] > b_updated["bypass"],
                        "expected a failed invalidation and a PostgreSQL read bypass")
                result["redis_outage"] = {"caption": "redis unavailable", "read_http": 200, "write_http": 200,
                                          "write_cache_error_delta": a_outage["error"] - a_updated["error"],
                                          "read_cache_bypass_delta": b_outage["bypass"] - b_updated["bypass"]}
            print("Reads and writes succeeded from PostgreSQL during the Redis outage", flush=True)

            with cluster.outage("kafka"):
                queued_id = a.upload(owner, "broker unavailable", tag + "-queued", png())
                queued = wait_for("failed Kafka publish", lambda: cluster.image_state(queued_id),
                                  lambda row: row["publish_attempts"] > 0 and row["publish_error"])
                require(queued["status"] == "PROCESSING" and not queued["published_at"] and not queued["processed_at"],
                        f"image job should remain in the outbox during the Kafka outage: {queued}")
                result["kafka_outage"] = {"image_id": queued_id, "upload_http": 202, "during_outage": queued}
            recovered = processed(cluster, queued_id)
            result["kafka_outage"]["after_restore"] = recovered
            require(b.call(f"/v1/images/{queued_id}")["image"]["status"] == "READY", "recovered image not visible via API")
            print("The outbox retained the job during the Kafka outage, then the worker decoded it after recovery", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", type=Path, default=Path(".tools/sis4/kubeconfig"))
    parser.add_argument("--context", default="kind-sis4")
    parser.add_argument("--namespace", default="sis4")
    parser.add_argument("--out", type=Path, default=Path(".tools/sis4/verification.json"))
    args = parser.parse_args()

    # External termination runs the same dependency restoration as Ctrl-C.
    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    result = {"started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "context": args.context, "namespace": args.namespace, "passed": False}
    try:
        verify(Cluster(args), result)
        result["passed"] = True
    except BaseException as error:
        result["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        result["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, indent=2) + "\n")
        print(f"Saved {args.out}", flush=True)


if __name__ == "__main__":
    main()
