# SIS4 scale-out and resilience results

The lab ran on December 5, 2026 (Asia/Almaty), on a single-node kind cluster.
PostgreSQL, Redis, Kafka, MinIO, the API and the worker shared the Docker VM.
The application used the SIS3 PostgreSQL service and the SIS4 migration. The
API deployed with 100m CPU requested and a 500m CPU limit per pod. The HPA
target was 65% of the CPU request and the range was one to four API pods.
[Cluster versions, topology, and resource settings](cluster-environment.txt).

## Workload and controls

- k6 2.2.0 sent REST/JSON requests through the Kubernetes NodePort. The
  fixed rate was 8,200 arrivals per second for 85 seconds per variant, with
  256 virtual users available. Every iteration made one request. Connections
  rotated periodically so pods added mid-run could receive traffic.
- The mix was 90% `GetImage` over 128 hot IDs, 5% first-page owner lists with
  a limit of 20, and 5% `CreateImage` calls with distinct idempotency keys.
  The seed created 1,024 `READY` metadata rows. Writes used a different
  owner, and the runner cleared its generated rows between variants.
- The single-pod uncached and cached runs both held HPA off. The third
  run kept Redis enabled and started at one pod with HPA on. Each variant
  warmed up for six seconds at 40 arrivals per second. The database, pool
  configuration, API image and request mix stayed fixed. Measurements ran
  once per variant, in that order.
- The latency percentiles use successful k6 HTTP request durations in
  milliseconds. This includes sending, waiting for, and receiving the
  response. Connection setup and dropped arrivals are reported separately.
  A dropped arrival had no available k6 virtual user. A 429 was a request
  that reached the API and encountered a full admission lane.

[k6 workload](../../scripts/sis4-load.js) · [Runner and sampling](../../scripts/sis4-load.py) · [Seed](../../scripts/sis4-seed.sql) · [k6 metric definitions](https://grafana.com/docs/k6/latest/using-k6/metrics/reference/).

## Before and after

| Configuration | Ready API pods | Started | Successful | Successful req/s | p95 (ms) | p99 (ms) | HTTP 429 | Timeouts | Dropped arrivals |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Redis disabled, fixed | 1 | 696,438 | 678,913 | 7,987.17 | 4.238 | 11.618 | 17,523 | 2 | 564 |
| Redis enabled, fixed | 1 | 696,920 | 694,777 | 8,101.79 | 0.727 | 3.101 | 2,140 | 3 | 82 |
| Redis enabled, HPA | 1 → 4 | 696,478 | 695,192 | 8,178.66 | 0.744 | 1.832 | 1,286 | 0 | 524 |

There were zero other HTTP or transport errors. Successful requests per second
uses k6's measured run time, including any time spent waiting for in-flight
iterations at the end. [Summary CSV](load/summary.csv) · [Uncached trace](load/one-uncached.json) · [Cached trace](load/one-cached.json) · [Autoscaled trace](load/autoscaled.json).

## Bottleneck analysis

### The uncached pod reached its CPU quota and queued for PostgreSQL

The API pod used 42.50 CPU-seconds over the 85-second offered window and
Kubernetes repeatedly sampled it at about 500m, its CPU limit. PostgreSQL
pool metrics recorded 82,995 connection waits and 145.82 cumulative seconds
of waiting across concurrent callers. Admission shed 17,515 reads and eight
writes. This identifies pressure at the API CPU quota and the eight-connection
pool. PostgreSQL peaked at 729m against a 1,500m limit, so the measurements
show pool contention without establishing saturation of the database host.

### Redis reduced database work and tail latency

At the same offered rate and one API pod, Redis served 624,819 cache hits
with 313 misses and 59 cache errors. The cache removes the PostgreSQL query
from most point reads. Pool waits fell from 82,995 to 211, with cumulative
pool wait time falling from 145.82 to 1.04 seconds across all concurrent
callers. Peak sampled PostgreSQL CPU fell from 729m to 242m. Successful p95
fell from 4.238 to 0.727 ms and p99 from 11.618 to 3.101 ms. Lists and writes
also shared a less contended pool. [Uncached trace](load/one-uncached.json) · [Cached trace](load/one-cached.json).

The single cached pod still reached 489m against its 500m quota and returned
2,140 HTTP 429 responses. Caching relieved PostgreSQL pressure while the API
still had to accept, parse and serve every HTTP request.

### HPA reduced the remaining tail and admission rejections

Around 31 seconds after the pre-load sample, HPA recorded 476% CPU utilization
of the 100m request and requested four replicas. The first sample with four
ready pods came around 36 seconds. By then the scrape counted all 1,286
rejections for the trial. The total did not increase in subsequent samples.
Near the end, Kubernetes sampled the four pods at about 161–176m each, below
the 500m per-pod limit. HPA still reported 169% on average against its 65%
target and stayed at the configured four-replica ceiling. [HPA and pod samples](load/autoscaled.json).

Compared with the cached single pod, adding replicas reduced successful p99
by 41% and HTTP 429 responses by 40%. Each pod added CPU allowance, read and
write admission slots, and up to eight PostgreSQL connections. Pool waits
fell to 96, while aggregate API CPU time rose from 40.94 to 51.28 CPU-seconds.
P95 rose by 0.017 ms and k6 dropped 524 arrivals versus 82. The fixed offered
rate limits the observable throughput gain. The startup period and load
generator are both included in the autoscaled trial.

### Scope

The runs used a small, intentionally hot metadata set and a generator on the
same local VM. The API pods shared one node and one PostgreSQL primary. The
benchmark deliberately exercised metadata. Image decode and storage work were
verified in the upload and outage checks below. A larger write fraction or
image-processing arrival rate would require separate measurements of pool
pressure and Kafka processing lag.

## Dependency failure checks

1. Pod A filled Redis and pod B subsequently hit the same entry. After pod A
   updated the caption, pod B missed and loaded the committed caption.
2. With Redis scaled to zero, the update and subsequent metadata read both
   returned HTTP 200. Cache error and bypass counters increased.
3. With Kafka scaled to zero, a real PNG upload returned HTTP 202 and its
   image stayed `PROCESSING`. PostgreSQL recorded one failed publish attempt.
   After Kafka recovered, the next publish succeeded and the worker recorded
   `READY` with 32 × 16 dimensions and one processing attempt. A download
   through the API NodePort matched the original bytes.

The test restored Redis, Kafka and the HPA minimum. The PostgreSQL-backed
tests also exercised malformed images, durable source retries, duplicate
delivery, and deletion concurrent with processing. [Live verification](verification.json) · [Validation log](validation.txt) · [Processing tests](../../internal/jobs/process_test.go).
