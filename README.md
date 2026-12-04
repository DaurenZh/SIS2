# Image hosting — SIS #2 protocols, SIS #3 database tuning, and SIS #4 resilience

This image hosting service implements part of the SIS1 design in Go, which was
approved in place of Java. SIS2 compares **gRPC/Protobuf over HTTP/2** with
**REST/JSON over HTTP/1.1** using the same business logic, timeout and retry
policy. SIS3 moves the metadata to PostgreSQL and measures database changes
with gRPC held constant. The saved SIS2 measurements use the earlier SQLite
implementation. SIS4 extends the PostgreSQL service with shared Redis caching,
Kafka-backed processing, and Kubernetes autoscaling.

[Run and test](#run-and-test) · [SIS4 scale-out and resilience](#sis4-scale-out-and-resilience) ·
[SIS3 database tuning](#sis3-database-tuning) ·
[SIS2 protocol implementation](#sis2-protocol-implementation) ·
[Image hosting architecture](#implemented-scope-and-sis-1-mapping)

## Run and test

Requires Go 1.24+ and Docker for PostgreSQL. The SIS3 lab scripts also use
Python 3. MinIO is optional. The repository includes the generated Protobuf
files. Install `protoc` if you need to regenerate them.

```sh
make postgres-up
make migrate
make check
make run-server
```

`make migrate` applies migrations explicitly. `make run-server` also applies
pending migrations during startup. `make check` runs the tests and `go vet`.
For an ordinary API session, `make postgres-up` followed by `make run-server`
is sufficient.

gRPC listens on `localhost:9090` and REST on `localhost:8080`. Metadata
persists in the PostgreSQL Docker volume. The server stores image bytes in
`./objects` by default and uses MinIO when configured. PostgreSQL is bound to
loopback port `15432`.
`make postgres-stop` stops it without deleting data.
Stop the server with Ctrl-C. Both listeners shut down gracefully.

### Real MinIO storage

Keep PostgreSQL running, then start MinIO and set the storage configuration.

```sh
docker compose up -d --build
curl --fail http://localhost:9000/minio/health/live
# Wait until the health request succeeds, then run:
set -a
. ./.env.example
set +a
go run ./cmd/server
```

The demo credentials are `minioadmin` / `minioadmin`. The MinIO console is
`http://localhost:9001`. `MINIO_CREATE_BUCKET=true` creates the `images` bucket
on server startup. With it disabled, provision the bucket beforehand.
`MINIO_REGION` defaults to `us-east-1`; set it if your MinIO uses another region.
An explicit region lets presigned URLs be generated without contacting MinIO.

Run the optional **real MinIO** integration test:

```sh
SIS2_TEST_MINIO_ENDPOINT=127.0.0.1:9000 make test
```

It uploads a PNG, repeats the upload with the same key, rejects a conflicting
caption, and checks downloaded bytes through a presigned URL. Without the env
variable the MinIO subtest is skipped; the local storage subtest still runs
when the PostgreSQL test URL is configured.

## SIS4 Scale-out and Resilience

1. [Caching](#1-caching)
2. [Asynchronous processing with Kafka](#2-asynchronous-processing-with-kafka)
3. [Resilience patterns](#3-resilience-patterns)
4. [Kubernetes and horizontal pod autoscaling](#4-kubernetes-and-horizontal-pod-autoscaling)
5. [Load test and bottleneck analysis](#5-load-test-and-bottleneck-analysis)

### 1. Caching

`REDIS_URL` enables a shared cache-aside path for `GetImage`. Either protocol
first checks Redis. On a miss it reads PostgreSQL and caches the Protobuf
representation of a `READY` image for up to 30 seconds. Upload state and owner
lists continue to come from PostgreSQL. Every API pod shares the same cache, so
adding a pod preserves the warm entries. [Redis cache-aside documentation](https://redis.io/docs/latest/develop/use-cases/cache-aside/).

A mutation invalidates the entry after its database commit. A Redis generation
token prevents a database read that started before invalidation from restoring
the stale entry. A failed cache operation is bounded by a 20 ms timeout and
metadata reads fall back to PostgreSQL. If invalidation itself fails, an
existing entry expires within its original lifetime. The `/metrics` endpoint
reports hits, misses, errors, and invalidations. In the live cluster pod B
hit the entry filled by pod A, then missed and read the new caption after
pod A committed an update. [Cache implementation](internal/service/cache.go) · [Live verification](sis4/results/verification.json) · [Tests](internal/service/cache_test.go).

### 2. Asynchronous processing with Kafka

With `ASYNC_IMAGE_PROCESSING=true`, completing an upload records the image as
`PROCESSING` and enqueues a durable PostgreSQL outbox row in the same transaction.
REST returns HTTP 202 for `PROCESSING`. Poll `GetImage` to see the latest
status. A keyed completion retry can replay the original accepted response.
The worker leases the outbox row and publishes the job to Kafka using the
image ID as its message key. The consumer reads the bytes from MinIO, validates
the image and persists either its dimensions and `READY` status, or `FAILED`
and a processing error. It commits the Kafka offset after persisting the
outcome. An image row lock and status check make repeat deliveries safe. Jobs
remain in PostgreSQL during broker downtime. After Kafka acknowledges a
publish, delivery depends on Kafka retaining that record. [Outbox migration](internal/database/migrations/002_async_images.sql) · [Publisher and consumer](internal/jobs/) · [Worker entry point](cmd/image-worker/main.go).

The live outage check stopped Kafka and uploaded a real PNG. The API returned
202 and the image stayed `PROCESSING`; the outbox showed a failed publication.
After Kafka returned, the second publication attempt succeeded and the worker
recorded `READY` at 32 × 16 pixels with one processing attempt. [Live verification](sis4/results/verification.json).

### 3. Resilience patterns

Separate concurrency limits for reads and writes preserve admission capacity
for mutations during read bursts. A full lane returns HTTP 429 or gRPC
`RESOURCE_EXHAUSTED`. In the lab each API pod has 64 read slots, 16 write
slots, and a one-second deadline for context-aware work. A shorter client
deadline still takes precedence. Existing idempotency keys protect write
retries. The read and write lanes share each pod's PostgreSQL pool, so lane
isolation preserves admission slots and both lanes can still wait for a
database connection. [Admission and timeout handling](internal/transport/admission.go) · [Cross-protocol tests](internal/transport/admission_test.go).

Liveness checks the API process. Readiness checks the PostgreSQL primary
through a separate one-connection pool. Redis and Kafka can fail while the
API remains ready. Redis reads fall back to PostgreSQL, and the worker retries
publication of durable outbox jobs when Kafka returns. On SIGTERM the API
marks itself unready, waits two seconds for endpoint propagation, then drains
open requests. [Server probes](cmd/server/health.go) · [Shutdown and limits](cmd/server/main.go) · [Kubernetes probes documentation](https://kubernetes.io/docs/concepts/workloads/pods/probes/).

The live Redis outage check returned HTTP 200 for both a metadata update and
the subsequent read. The cache metrics recorded the error and bypass, and the
response contained the committed caption. Reproduce both dependency outages
and the cross-pod checks in the dedicated SIS4 cluster with Python 3.

```sh
python3 scripts/sis4-verify.py --out .tools/sis4/verification.json
```

### 4. Kubernetes and horizontal pod autoscaling

The local lab uses a separate `kind-sis4` cluster and namespace. API pods share
PostgreSQL, Redis, Kafka and MinIO. The API HPA uses the Metrics API and targets
65% of a 100m CPU request, with a range of one to four replicas. [Deployment manifests](k8s/sis4/) · [HPA documentation](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/).

Run the setup from the repository root with Docker running and `kubectl` installed.

```sh
sh scripts/sis4-up.sh
kubectl --kubeconfig .tools/sis4/kubeconfig --context kind-sis4 -n sis4 get deploy,pod,svc,hpa
kubectl --kubeconfig .tools/sis4/kubeconfig --context kind-sis4 -n sis4 top pods
```

The script installs kind v0.31.0 locally, creates a Kubernetes v1.35.0 cluster,
deploys Metrics Server, and builds the API and worker images. REST is available
at `http://127.0.0.1:18084` and gRPC at `127.0.0.1:19094`. The lab has one node,
one PostgreSQL primary, one Redis instance, one Kafka broker and one MinIO
instance. PostgreSQL, Kafka and MinIO use persistent volumes. [Setup script](scripts/sis4-up.sh) · [Tested cluster and limits](sis4/results/cluster-environment.txt) · [NodePort mapping](https://kind.sigs.k8s.io/docs/user/configuration/#nodeport-with-port-mappings).

For a host-side download, use `GET /v1/objects/<object_key>` through the REST
NodePort. MinIO's presigned hostname is internal to this cluster.

### 5. Load test and bottleneck analysis

k6 offered 8,200 REST requests per second for 85 seconds in each configuration.
The mix was 90% point reads against 128 hot image IDs, 5% owner lists, and 5%
metadata creates. Latency percentiles cover successful HTTP requests.

| Configuration | Ready pods | Successful req/s | p95 | p99 | HTTP 429 | k6 dropped |
|---|---:|---:|---:|---:|---:|---:|
| One pod, Redis disabled | 1 | 7,987 | 4.238 ms | 11.618 ms | 17,523 | 564 |
| One pod, Redis enabled | 1 | 8,102 | 0.727 ms | 3.101 ms | 2,140 | 82 |
| Redis and HPA enabled | 1 → 4 | 8,179 | 0.744 ms | 1.832 ms | 1,286 | 524 |

**Caching relieved PostgreSQL pool contention.** Redis served 624,819 cache
hits in the single-pod trial. Pool waits fell from 82,995 to 211 and peak
sampled PostgreSQL CPU fell from 729m to 242m. The sole API pod still reached
489m against its 500m CPU limit.

**Scaling relieved the per-pod overload.** The HPA requested four replicas
around 31 seconds into the run. All four were ready by the sample at 36 seconds
and the admission rejection counter stayed flat from that point. Compared with
the cached single pod, p99 fell by 41%. The HPA run had a slightly higher p95
and more arrivals dropped by k6. It includes the startup period at one pod.

Run the comparison against the dedicated cluster with Python 3 and Docker.

```sh
python3 scripts/sis4-load.py --rate 8200 --seconds 85 --vus 256 --out .tools/sis4/reproduction
```

The runner temporarily disables HPA for the two controlled single-pod trials
and restores Redis and HPA at the end. [Full bottleneck analysis](sis4/results/REPORT.md) · [Summary CSV](sis4/results/load/summary.csv) · [HPA and metrics trace](sis4/results/load/autoscaled.json) · [Go validation](sis4/results/validation.txt).

### SIS4 conclusion

Shared Redis absorbed repeated metadata reads, the transactional outbox kept
uploads recoverable during broker downtime, and Kubernetes added API replicas
under CPU load. Across the baseline and final configuration, successful p99
fell from 11.618 to 1.832 ms at the same offered rate. These measurements cover
a hot metadata workload on one local node. The live upload and outage checks
separately verify Kafka and MinIO behavior.

## SIS3 Database Tuning

The lab tunes PostgreSQL for image metadata and social interactions. It holds
the gRPC transport fixed and uses a separate control for each database change.

1. [Design the schema and indexes for the workload](#1-design-the-schema-and-indexes-for-the-workload)
2. [Analyze query plans with EXPLAIN ANALYZE](#2-analyze-query-plans-with-explain-analyze)
3. [Apply partitioning, read replicas, and connection pooling](#3-apply-partitioning-read-replicas-and-connection-pooling)
4. [Before/after benchmark with p95/p99 and explanation of every gain](#4-beforeafter-benchmark-with-p95p99-and-explanation-of-every-gain)

[SIS3 conclusion](#sis3-conclusion) · [Inspect and reproduce SIS3](#inspect-and-reproduce-sis3)

### 1. Design the schema and indexes for the workload

#### Workload and Seed Data

SIS1 assumes 100 million daily users and 50 image views per user, or about
5 billion views per day. It also assumes 230 million write API calls per day
when upload creation and completion are counted separately. Views may be
served by a CDN, and one API call can issue several SQL statements. These
assumptions motivate a read-heavy scenario for the laptop lab. The lab's
operation mix is an explicit design choice. [Workload specification](sis3/workload.json).

| Seed table | Verified rows | Distribution |
|---|---:|---|
| `users` | 20,000 | Valid owners and interaction authors |
| `images` | 1,000,000 | 90% `READY`, 5% `PENDING`, 5% `DELETED`. One owner has 50,000 images |
| `likes` | 3,000,000 | Unique image/user pairs |
| `comments` | 1,000,000 | Valid image/author references |
| `share_links` | 100,000 | Share tokens with expiry timestamps |
| `idempotency` | 250,000 | Valid Protobuf replay records. 12,500 are expired at the seed cutoff |

Images span 12 months, and most captions contain 80 characters with a small
1,000-character sample. The synthetic read trace chooses 80% of its targets
from a hot set containing 20% of the `READY` images. The seed records its
timestamp anchor and runs `VACUUM (ANALYZE)` to refresh planner statistics.
The inspection verifies row counts and counters. Tables and indexes occupy
about 1.58 GiB. Object keys in the seed are metadata placeholders.
[Measured dataset and sizes](sis3/results/baseline/inspection.json).

| Profile | Purpose |
|---|---|
| `get` | `GetImage` by primary key as a control |
| `owner-first` | Latest 20 `READY` images for the large owner |
| `owner-deep` | 20 images after the 10,000th `READY` row for the same owner |
| `mix` | 85% GET, 10% list, 3% new like, 1% create comment, 1% create image |
| `like-insert` | New likes distributed across images, with matching counter updates |
| `like-hot-duplicate` | Repeated like for one existing pair, exercising the row lock and duplicate check |
| `expiry-candidates` | SQL lookup of the first 500 expired replay keys, ordered by expiry and key |
| `like-probe` | SQL lookup of one known image/user pair for the partitioning comparison |

#### PostgreSQL Schema and Indexes

PostgreSQL fits the relationships in the metadata workload. Foreign keys
connect users, images, and interactions. One transaction can add a keyed comment,
increment its image counter, and save a replay response. The B-tree indexes
support both point lookups and ordered owner lists. The lab uses PostgreSQL
18.7 with two CPUs and 2 GiB of memory. The exact image is pinned in the
[Compose configuration](compose.postgres.yaml).

| Table | Columns | Constraints and purpose |
|---|---|---|
| `users` | `user_id`, `username`, `created_at` | `user_id` is the primary key. `username` is unique |
| `images` | `image_id`, `owner_id`, `caption`, `status`, `object_key`, `likes_count`, `comments_count`, `shares_count`, `created_at`, `updated_at`, `deleted_at` | `image_id` is the primary key. `owner_id` references `users`. Checks enforce nonnegative counters, valid states, a key for `READY`, and a deletion timestamp for `DELETED` |
| `comments` | `comment_id`, `image_id`, `user_id`, `text`, `created_at` | `comment_id` is the primary key. Image and author must exist. Text must contain a non-space character |
| `likes` | `image_id`, `user_id`, `created_at` | The composite primary key `(image_id, user_id)` allows one like per user and image. Both IDs are foreign keys |
| `share_links` | `token`, `image_id`, `user_id`, `created_at`, `expires_at` | The token is the primary key. Expiry must follow creation |
| `idempotency` | `key`, `fingerprint`, `response`, `expires_at` | The request key is the primary key. The fingerprint is a 32-byte SHA-256 hash. The saved response is serialized Protobuf |

The first-page list filters by `owner_id` and `status = 'READY'`, then orders by
`created_at DESC, image_id DESC`. In `images_by_owner (owner_id, created_at DESC,
image_id DESC)`, the leading owner column finds that user's range. The next
two columns already sort the rows in the order the API needs. `image_id`
breaks ties when timestamps match. A get by ID uses `images_pkey`. A like-pair
lookup uses `likes_pkey`, and replay looks up the operation by `idempotency_pkey`.
The expiry scan uses a different access pattern because its predicate is on
`expires_at`. The migration defines these keys and the owner index.
[Baseline migration](internal/database/migrations/001_baseline.sql).

Two additional indexes address specific queries:

- `idempotency_by_expiry (expires_at, key)` follows the expiry predicate and
  sort order for selecting up to 500 expired keys. Every replay insert also
  maintains the index. [Expiry index SQL](sis3/sql/expiry-index.sql).
- `images_ready_by_owner (owner_id, created_at DESC, image_id DESC) WHERE status = 'READY'`
  contains only rows that the owner-list query can return. The experiment
  adds it beside the full owner index. Completing a seeded `PENDING` image
  exercises the cost of adding it to the partial index. [Partial index SQL](sis3/sql/ready-index.sql).

#### Transactions and Migration Safety

Startup applies pending SQL files in filename order inside one transaction. A
transaction-level advisory lock prevents two server instances from applying
migrations concurrently. `schema_migrations` records the filename, SHA-256
checksum, and application time. Startup rejects an edited migration whose
checksum differs from the recorded value. Add a new numbered SQL file for
each later schema change. [Migration runner](internal/database/database.go).

Read the implementation in this order:

1. [001_baseline.sql](internal/database/migrations/001_baseline.sql): six domain
   tables, foreign keys, state/counter checks, and the existing owner-list index.
   `schema_migrations` is an additional infrastructure table tracking applied files.
2. [database.go](internal/database/database.go): a bounded `database/sql` pool
   using the pgx driver, and transactional, checksum-verified migrations.
3. [service.go](internal/service/service.go): PostgreSQL queries and transaction
   boundaries. A transaction-scoped advisory lock serializes the same idempotency
   key, including a key whose replay row does not exist yet. Different keys can
   proceed concurrently. `READ COMMITTED` makes a waiting request see the first
   request's committed replay on its next query. The hash only chooses the lock;
   the full key and request fingerprint decide replay correctness.
4. [postgres_test.go](internal/service/postgres_test.go): two independent pools
   replay one write; concurrent social actions preserve counters; failed
   transactions roll back every change; completion waits for a concurrent delete.
5. [cmd/server/main.go](cmd/server/main.go): opens the database before listeners,
   then keeps both transports connected to the same service.

Image mutations lock the image row with `SELECT ... FOR UPDATE` before checking
its state. Likes use `ON CONFLICT DO NOTHING`; only a newly inserted like
increments the counter, using `UPDATE ... RETURNING`. Comments and shares commit
with their counter updates and replay records. Unique usernames are enforced by
PostgreSQL, including concurrent creates. Deadlock/serialization errors become
`ABORTED`; the existing client retries the complete safe operation, never just
an individual SQL statement. Transaction locks are released on commit/rollback.
See PostgreSQL's [locking](https://www.postgresql.org/docs/18/explicit-locking.html)
and [transaction retry](https://www.postgresql.org/docs/18/mvcc-serialization-failure-handling.html)
documentation.

The baseline retains prefixed `text` IDs and API timestamp strings. PostgreSQL
stores timestamps as `timestamptz` and stores replay hashes and responses as
`bytea`. An object key identifies the image bytes in the storage backend.
Keeping counters on the image lets the list return counts without aggregating
the interaction tables. Updates to a popular image share its row lock. Images
have `updated_at` and `deleted_at`, and each owner references an existing user.
The demo and load scripts create a user before creating images. The redundant
legacy `images.idempotency_key` column is absent in the new schema. Old SQLite
files are left untouched; their data is **not imported** into PostgreSQL.

### 2. Analyze query plans with EXPLAIN ANALYZE

`EXPLAIN ANALYZE` executes the statement and records how PostgreSQL ran it.
`Index Cond` shows what the index can use to narrow the scan. `Filter` and
`Rows Removed by Filter` show rows examined and discarded after the scan found
them. `BUFFERS` shows block accesses, including shared hits and reads. The gRPC
latency also includes waiting for a Go pool connection, serialization, and
the client/server round trip. [PostgreSQL EXPLAIN guide](https://www.postgresql.org/docs/18/using-explain.html).

| Baseline plan | What PostgreSQL did | Design decision |
|---|---|---|
| [Image lookup](sis3/results/baseline/plans/image_lookup.json) | Primary-key index scan, one row | Keep as a control for query tuning |
| [First owner page](sis3/results/baseline/plans/owner_large_first.json) | Owner index scan, two rows filtered before it found 21 | Measure any additional gain from a `READY` partial index |
| [Deep cursor](sis3/results/baseline/plans/owner_deep_cursor.json) | Owner index scan, 11,111 rows filtered before it found 21 | Move the cursor boundary into the index condition |
| [Expired-key candidates](sis3/results/baseline/plans/expiry_candidates.json) | Parallel sequential scan and sort, then a limit of 500 | Test whether an expiry/key index can walk the matches in order |
| [Like-pair lookup](sis3/results/baseline/plans/like_pair_probe.json) | Index-only scan on `(image_id, user_id)` | Compare with the corresponding partition-local index after partitioning |

The list fetches 21 rows for a 20-item page. The extra row determines whether
there is another page. Each saved plan has a companion file with the SQL and
bound parameters.
[Baseline plans](sis3/results/baseline/plans).

#### Cursor Predicate Experiment

The first tuning change replaces the condition for a request that includes a
cursor. [Shared list queries](internal/query/images.go).

```sql
-- Before
created_at < $2 OR (created_at = $2 AND image_id < $3)
-- After
(created_at, image_id) < ($2, $3)
```

PostgreSQL compares the timestamp first and compares IDs when timestamps tie.
Both columns are `NOT NULL`, so the new predicate preserves the same exclusive
cursor boundary and descending order. It lets the existing owner/time/ID B-tree
start at the cursor. The API and cursor encoding stay compatible.
[The equivalence test](internal/query/cursor_test.go) checks tied timestamps,
boundary cases, owner/status filtering, and complete pagination.

| Plan evidence | Original `OR` predicate | Row comparison |
|---|---|---|
| Index | `images_by_owner` | `images_by_owner` |
| `Index Cond` | `owner_id` equality | `owner_id` equality and timestamp/ID cursor boundary |
| Rows filtered | 11,111 | 3 |
| Rows returned to the service | 21 | 21 |
| Shared block accesses (hits + reads) | 11,326 | 28 |

The old scan starts at the newest image for the owner and filters until it
passes the cursor. The new scan seeks to the cursor boundary in the same
B-tree. It still checks `status = 'READY'` on the rows it finds. Both plans
produce the same page. [Plan comparison](sis3/results/cursor-predicate/plan-comparison.json).

#### Plans with the additional indexes

| Query | Before | With the additional index |
|---|---|---|
| Find 500 expired replay keys | Parallel sequential scan and sort | Ordered index-only scan with zero heap fetches |
| Hourly delete of expired replay rows | Sequential scan | Bitmap index scan and bitmap heap scan before deleting the rows |
| Owner list with tuple cursor | Full owner index finds the cursor and filters three rows | Partial index finds the cursor and filters zero rows |

The expiry candidate probe and hourly delete are separate queries. The delete
plan executes inside a transaction that rolls back on a disposable clone.
The write diagnostics also roll back after running fixed 1,000-row statements
with `EXPLAIN (ANALYZE, BUFFERS, WAL)`. Full-page WAL images depend on the page
state and checkpoint. [Expiry plans](sis3/results/expiry-index/plans) ·
[READY plans](sis3/results/ready-index/plans) ·
[Expiry write diagnostic](sis3/sql/expiry-write-plan.sql) ·
[READY write diagnostic](sis3/sql/ready-write-plan.sql).

<a name="sis3-tuning-stages"></a>

### 3. Apply partitioning, read replicas, and connection pooling

#### Partitioning likes

The migration locks `likes`, copies its data into eight hash partitions
keyed by `image_id`, checks the copy count, and swaps the tables in one
transaction. The `(image_id, user_id)` key includes the partition key, so
duplicate pairs reach the same child and its unique index. The service
continues inserting into the parent. The storage report sums physical heap
and index bytes across the leaves. [Partition migration](sis3/sql/partition-likes.sql) ·
[Correctness test](internal/service/partition_test.go).

The migration ran on a clone with 3 million likes. The saved plan accesses
`likes_p2` alone and prunes the other seven partitions.
[Partitioned lookup plan](sis3/results/partition/plans/after/plans/like_pair_probe.json).

#### Replica reads

The standby receives the primary's write-ahead log (WAL) asynchronously and
serves read queries on port `15433`. Setting `REPLICA_DATABASE_URL` opts this
deployment's list requests into replica reads that can be stale. `GetImage`,
mutations, and idempotency replays use the primary. The service samples WAL
positions every 500 ms and checks that replay is active. It falls back to the
primary if the sample is old, lag exceeds 1 MiB, or the replica read fails
or takes longer than its 150 ms budget. [Routing implementation](internal/service/replica.go) ·
[Compose standby](compose.replica.yaml).

The live check paused replay and updated an image. Primary GET returned the
new caption, the paused standby still held the old caption, and list reads
fell back to the primary. The standby served lists again after replay reached
the write's WAL position. [Replay-pause and recovery validation](sis3/results/replica/post-reseed/validation.json).

Both benchmark variants use the same streaming primary and standby. The
primary pool cap is five in each variant. Enabling routing adds a second
pool capped at five connections for standby reads. The standby contributes
two CPUs and 2 GiB to this lab topology.

#### Connection pool sizing

The baseline has one pooled connection. Integration tests configure eight
to exercise concurrent requests.
`-db-max-open` caps open connections and `-db-max-idle` caps the idle connections
kept for reuse. Idle connections can expire after one minute, and connections
are rotated after five minutes. When the metrics listener is enabled, the server
exports the count and duration of pool waits and the numbers of open and in-use
connections. [Pool metrics](internal/observability/metrics.go).

The pool sweep runs the same mix at 16 and 64 workers, with connection caps
of 1, 5, 20, or 100. Pool wait per request measures the time spent borrowing
a connection. A request can still wait on CPU, locks, and storage after
acquiring one. The report includes sampled peak open connections because
the configured cap can exceed the number of workers. [Pool configuration](internal/database/database.go).

To try the lower-tail setting with the local demo URL configured below, run
`go run ./cmd/server -db-max-open 20 -db-max-idle 20`.

### 4. Before/after benchmark with p95/p99 and explanation of every gain

#### Benchmark method

The baseline uses the initial primary, unique, and owner indexes and one
application pool connection. The gRPC client and server are separate processes
with `GOMAXPROCS=2` each. Every trial warms for 10 seconds, measures for 30
seconds, and lets in-flight calls finish. Each configuration runs three times,
with the order reversed in the second repetition. Each call gets one attempt
and a two-second deadline. Latency includes failed calls, and the report shows
the error count.

The four core workloads run at 1, 16, and 64 workers. The targeted like
profiles use 16 workers. The two SQL probes use one. Each trial starts from
a fresh clone of `sis3_seed_v1`, so write traffic and warmup affect only that
trial's copy. The scripts verify that new calls insert the expected number of
rows and duplicate likes leave the count alone.

**p95** and **p99** are the times at which 95% and 99% of measured requests
have completed. Each trial sorts its latencies and uses the nearest rank.
The summary takes the median of the three trials' p95 values and does the same
for p99. **RPS** counts completed calls per second. The workers issue the next
call after receiving a reply, so the load model is closed loop. These results
describe this seeded workload on a laptop.

The [paired cursor runner](scripts/sis3-cursor.py) rebuilds the original
server and plan tool from the saved source and compares the two predicates
with the original indexes and a one-connection pool. The 24 trials each use
10 seconds of warmup and 30 seconds of measurement.

The [follow-up runner](scripts/sis3-tune.py) starts from the same seed and
tuple predicate. It changes the relevant index, table layout, pool cap, or
routing for one experiment at a time. Index and partition trials use a pool
cap of one. Each configuration runs three times with a 5-second warmup and
a 12-second measurement. Its 72 trials completed 5,283,240 measured calls
with zero errors and retries. Results are compared within each experiment
using controls measured alongside the treatment.

#### Original baseline

The completed baseline is in [REPORT.txt](sis3/results/baseline/REPORT.txt), with
[individual repetitions](sis3/results/baseline/raw.csv) and
[median results](sis3/results/baseline/summary.csv). All 48 trials completed:
3,320,952 measured calls, zero errors and zero retries. Seed preservation was
checked after the experiment, and every trial's table growth matched its calls.

These gRPC results use **16 clients** and a **one-connection pool**.

| Workload | RPS | p95 ms | p99 ms |
|---|---:|---:|---:|
| GET | 3,681.7 | 12.240 | 18.950 |
| First owner page | 3,549.1 | 12.715 | 19.537 |
| Deep owner cursor | 607.8 | 73.599 | 112.624 |
| Mixed workload | 2,689.2 | 18.277 | 27.104 |

At 64 workers, median average pool wait per request was 16.326 ms for GET
and 102.557 ms for the deep cursor. The original cursor predicate held the
pool's single connection while PostgreSQL scanned the earlier rows.
[Baseline results CSV](sis3/results/baseline/summary.csv).

#### Before/after results

Times are in milliseconds. Each value is the median of three per-trial
percentiles. SQL probes measure database calls through the Go driver. gRPC
timing also includes network, serialization, and application work.

| Change and workload | Workers | p95 before → after (ms) | p99 before → after (ms) |
|---|---:|---:|---:|
| [Cursor predicate](sis3/results/cursor-predicate/REPORT.txt), deep list | 1 | 1.923 → 0.418 | 2.179 → 0.624 |
| Cursor predicate, deep list | 16 | 76.821 → 12.723 | 119.122 → 19.346 |
| Cursor predicate, deep list | 64 | 302.603 → 54.698 | 479.905 → 83.847 |
| Cursor experiment, unchanged GET control | 16 | 11.548 → 11.706 | 17.570 → 17.877 |
| [Expiry index](sis3/results/expiry-index/REPORT.txt), SQL lookup of 500 expired keys | 1 | 36.270 → 0.461 | 39.718 → 0.794 |
| Expiry index, create image | 16 | 92.540 → 91.780 | 142.016 → 138.549 |
| [READY partial index](sis3/results/ready-index/REPORT.txt), deep list | 16 | 12.887 → 12.771 | 20.016 → 19.788 |
| READY partial index, complete upload | 16 | 51.954 → 54.952 | 78.485 → 81.408 |
| [Hash partitioning](sis3/results/partition/REPORT.txt), like-pair SQL lookup | 1 | 0.265 → 0.281 | 0.347 → 0.354 |
| Hash partitioning, like insert | 16 | 78.495 → 80.675 | 120.026 → 130.982 |
| [Replica routing](sis3/results/replica-routing/REPORT.txt), deep list | 16 | 3.543 → 3.499 | 5.100 → 4.990 |
| Replica routing, mixed workload | 16 | 5.211 → 4.899 | 7.854 → 7.534 |
| [Pool cap 1 → 20](sis3/results/pool/REPORT.txt), mixed workload | 16 | 16.461 → 3.144 | 24.776 → 6.688 |
| Pool cap 1 → 20, mixed workload | 64 | 64.718 → 9.226 | 100.383 → 13.241 |

The cursor experiment reran the original query as its control. Its 16-worker
before p99 is 119.122 ms, compared with 112.624 ms in the original baseline.
[Per-pair cursor measurements](sis3/results/cursor-predicate/paired.csv).

The pool sweep below shows the throughput and queueing tradeoff at 64 workers.

| Pool cap, 64 workers | Sampled peak open | RPS | p95 ms | p99 ms | Pool wait ms/request |
|---|---:|---:|---:|---:|---:|
| 1 | 1 | 2,932 | 64.718 | 100.383 | 21.405 |
| 5 | 5 | 8,472 | 21.270 | 32.361 | 6.858 |
| 20 | 20 | 17,013 | 9.226 | 13.241 | 2.377 |
| 100 | 64 | 18,878 | 11.011 | 39.338 | 0.000 |

#### Explanation of each measured result

- **Cursor predicate.** The tuple comparison moves the timestamp and ID into
  `Index Cond`. The existing index seeks directly to the cursor and filters
  three rows where the original plan filtered 11,111. At 16 workers,
  throughput increased from 591 to 3,542 RPS, and the median paired p99
  reduction was 83.2%. The unchanged GET control had similar latency.
  [Cursor plan comparison](sis3/results/cursor-predicate/plan-comparison.json).
- **Expiry index.** The index already orders the keys, so PostgreSQL can stop
  after finding 500 without a table scan and sort. Lookup p99 dropped by 98%.
  The hourly delete also has to change heap rows and maintain indexes. The
  index adds 9.7 MiB, and the fixed 1,000-row replay insert probe produced
  3,022 WAL records versus 2,011. API create latency varied across runs.
  [Expiry results](sis3/results/expiry-index/REPORT.txt).
- **READY partial index.** The tuple plan was already discarding only three
  rows. Removing that check made little difference to list latency. The
  added index uses 97.4 MiB. Completing an image now maintains both owner
  indexes, and the 1,000-row transition generated 5,012 WAL records versus
  4,012. Upload-completion p99 rose by 3.7%. The original owner index gives
  the better storage and write tradeoff here. [READY results](sis3/results/ready-index/REPORT.txt).
- **Partitioning.** The sampled lookup uses a 47.2 MiB child index. Total index
  storage is 383.8 MiB across eight children versus 385.3 MiB originally.
  Both layouts already find the pair with a primary-key lookup, so latency
  stayed close. The write path still updates the image counter and like-insert
  p99 rose by 9.1%. The migration held a table lock during the copy and swap,
  which took 55.2 seconds outside the timed window. [Partition results](sis3/results/partition/REPORT.txt).
- **Replica routing.** The standby served 539,743 lists including warmup. In
  the mix, primary pool wait fell from 1.216 to 1.109 ms per request and
  p99 fell by 4.1%. Deep-list latency was similar on the two servers.
  The separate replay-pause check verified fallback and recovery.
  [Replica results](sis3/results/replica-routing/REPORT.txt).
- **Connection pooling.** At 64 workers, a cap of 20 reduced pool wait from
  21.405 to 2.377 ms per request and cut p99 by 86.8%. At a cap of 100, the
  64 workers opened at most 64 connections. Pool wait dropped to zero and
  throughput rose, while p99 rebounded to 39.338 ms. Requests can still
  queue after checkout. A cap of 20 gave the best measured tail latency.
  [Pool results](sis3/results/pool/REPORT.txt).

Each report includes the exact workload and resource settings. Use
`summary.csv` for medians and `raw.csv` or `trials/` for individual runs.
See `plans/` and `experiment.json` for the query evidence and experiment
configuration. [Baseline artifacts](sis3/results/baseline) ·
[Cursor artifacts](sis3/results/cursor-predicate).

### SIS3 Conclusion

The PostgreSQL schema supports the measured metadata workload with foreign keys,
unique keys, and indexes for point lookups and owner lists. The two largest
improvements in the gRPC experiments came from changing the cursor predicate
and increasing the connection pool cap. At 16 workers, deep-list p99 fell
from **119.122 to 19.346 ms** because PostgreSQL could seek directly to the
cursor in the existing index. In the mixed workload at 64 workers, increasing
the pool cap from 1 to 20 reduced p99 from **100.383 to 13.241 ms** and
substantially reduced connection wait. [Cursor report](sis3/results/cursor-predicate/REPORT.txt) ·
[Pool report](sis3/results/pool/REPORT.txt).

The expiry index cut p99 for selecting 500 expired keys from **39.718 to
0.794 ms**, with additional WAL on inserts. The partial `READY` index gave
little list benefit and slowed upload completion. Hash partitioning pruned
seven of eight partitions in the lookup plan, while like-insert p99 rose
by 9.1%. Those results favor the original owner index and likes layout for
the tested workloads. [Expiry report](sis3/results/expiry-index/REPORT.txt) ·
[READY report](sis3/results/ready-index/REPORT.txt) · [Partition report](sis3/results/partition/REPORT.txt).

Replica routing reduced mixed-workload p99 from **7.854 to 7.534 ms** and moved
eligible lists off the primary. The replay-pause test verified fallback to the
primary and a return to standby reads after catch-up. Use the standby for lists
that tolerate lag and the primary for writes and fresh reads. Each timing
compares a change with its own control on the lab workload. [Replica report](sis3/results/replica-routing/REPORT.txt) ·
[Replay-pause validation](sis3/results/replica/post-reseed/validation.json).

### Inspect and Reproduce SIS3

These commands show the saved results during the defense and complete without
starting a load test.

```sh
cat sis3/results/baseline/REPORT.txt
cat sis3/results/cursor-predicate/REPORT.txt
cat sis3/results/cursor-predicate/plan-comparison.json
cat sis3/results/pool/REPORT.txt
cat sis3/results/partition/REPORT.txt
cat sis3/results/replica-routing/REPORT.txt
```

From `SIS2/`, start the database and create or verify the seed. The lab uses a
separate database named `sis3_seed_v1`. Store this run's inspection under
`.tools/` to preserve the saved evidence. Close sessions connected to the
seed database before a benchmark so PostgreSQL can clone it.

```sh
make postgres-up
python3 scripts/sis3-baseline.py --phase seed --out .tools/sis3-seed
```

The cursor comparison uses its saved source snapshot and takes about 16
minutes plus cloning and checks. The examples use the default Compose project
name `sis2`. Substitute your project name if you set one at startup.

```sh
cursor_src=$(mktemp -d "$PWD/.tools/sis3-cursor.XXXXXX")
tar -xzf sis3/results/cursor-predicate/source.tar.gz -C "$cursor_src"
(
  cd "$cursor_src"
  mkdir -p .tools
  COMPOSE_PROJECT_NAME=sis2 python3 scripts/sis3-cursor.py --out sis3/results/cursor-rerun
)
```

The original baseline run takes about 32 minutes plus overhead. Extract its
source archive to reproduce the original `OR` query.

```sh
mkdir -p .tools
baseline_src=$(mktemp -d "$PWD/.tools/sis3-baseline.XXXXXX")
tar -xzf sis3/results/baseline/source.tar.gz -C "$baseline_src"
(
  cd "$baseline_src"
  COMPOSE_PROJECT_NAME=sis2 python3 scripts/sis3-baseline.py \
    --phase all --out sis3/results/reproduced-baseline
)
```

For correctness checks, use `make check` with PostgreSQL running. The
integration tests cover migration checksums, idempotency across two pools,
counter updates, rollbacks, and cursor equivalence. [Baseline validation](sis3/results/baseline-validation.txt) ·
[Cursor validation](sis3/results/cursor-predicate/validation.txt).

#### Run the tuning stages

The runner applies the schema scripts to disposable copies of the seed. The
standby has its own data volume. Run the stages in sequence. This order measures
replica routing before the standby is stopped for the single-primary trials.

```sh
mkdir -p .tools
run_dir=$(mktemp -d "$PWD/.tools/sis3-tuning.XXXXXX")
make sis3-replica-up
python3 scripts/sis3-replica-check.py --out "$run_dir/replica-check"
python3 scripts/sis3-tune.py replica --out "$run_dir/replica-routing"
make sis3-replica-stop
for stage in expiry-index ready-index pool partition; do
  python3 scripts/sis3-tune.py "$stage" --out "$run_dir/$stage"
done
```

The shorthand `make sis3-tune STAGE=pool` uses the default result directory
under `sis3/results/`. Use a fresh `--out` path when the directory already
holds a result. Enable replica reads for the demo API by starting the standby
and passing its URL.

```sh
REPLICA_DATABASE_URL='postgres://sis3:sis3_local_password@127.0.0.1:15433/sis3?sslmode=disable' make run-server
```

If the standby was offline long enough for the primary to recycle the WAL it
needs, the standby log says its requested segment was removed. Reseed it from
the primary. This archives the previous data directory in the standby volume
and takes a fresh base backup.

```sh
sh scripts/sis3-replica-up.sh --reseed
```

For direct Go commands, export the local demo URLs.

```sh
export DATABASE_URL='postgres://sis3:sis3_local_password@127.0.0.1:15432/sis3?sslmode=disable'
export SIS3_TEST_DATABASE_URL="$DATABASE_URL"
go run ./cmd/migrate                 # safe to repeat; startup also applies pending files
go test -race -count=1 ./...         # includes PostgreSQL integration tests
go run ./cmd/server -db-max-open 1 -db-max-idle 1
```

`make check` uses the local test URL by default. Bare `go test` without
`SIS3_TEST_DATABASE_URL` skips database integration tests explicitly; setting an
unreachable URL fails them. Each test creates and drops its own random schema,
so it never resets the application's tables. The test user needs schema creation
permissions. Optional real MinIO tests additionally need `SIS2_TEST_MINIO_ENDPOINT`.

## Implemented scope and SIS #1 mapping

```mermaid
flowchart LR
    G[Go client] -->|gRPC / HTTP2 / Protobuf| A[gRPC adapter]
    R[REST client] -->|HTTP1.1 / JSON| B[REST adapter]
    A --> S[Shared metadata service]
    B --> S
    S -->|Writes and fresh reads| D[(PostgreSQL primary)]
    D -.->|Asynchronous WAL| P[(Optional PostgreSQL standby)]
    S -.->|Lists when replica routing is enabled| P
    S -.->|SIS4 READY image cache| C[(Redis)]
    U[Multipart upload client] --> H[REST upload handler]
    H --> S
    H --> M[(MinIO / S3 API)]
    M -->|Presigned GET URL| U
    D -->|SIS4 outbox jobs| W[Image worker]
    W <-->|Publish and consume| K[(Kafka)]
    W -->|Decode original bytes| M
    W -->|Persist processing result| D
```

| SIS #1 component | Implemented here | Limit |
|---|---|---|
| Image metadata service | Create, complete upload, get, update caption, soft delete, cursor list | Reduced image model; no tags or variants |
| Interaction service | Users, comments, likes, share tokens and counters | Same process/database for a small project |
| DynamoDB / Cassandra | PostgreSQL transactions and persistent rows | Primary with optional read standby, one pooled connection in the baseline |
| S3 | Real MinIO object upload and presigned GET URL | One local MinIO instance, no production durability claim |
| Async image worker | Kafka-backed `PENDING → PROCESSING → READY / FAILED` in SIS4 | Decodes and validates original files, resizing is future work |
| Redis | Shared `GetImage` cache in SIS4 | Short-lived metadata cache for `READY` images |
| API gateway, CDN, auth | Omitted | Local lab with direct API access |

The multipart endpoint proxies bytes through this service for a simple demo.
In SIS #1 the client uploads directly to S3 using a presigned **PUT** URL.
The implemented presigned **GET** URL is for downloads. Metadata benchmarks
exclude image-byte transfers and MinIO calls.

`CreateImage` makes `PENDING` metadata. Completion requires a nonempty object
key. The default synchronous mode marks it `READY`. In SIS4 the worker
validates the bytes before marking it `READY`. Lists return only `READY` images.
Delete marks `DELETED`, hides it from reads and lists, and prevents later updates
or job deliveries from reviving it. Raw bytes remain for future cleanup.
`GetImage` exposes pending and processing metadata for polling.

Share-link creation stores a random token and expiry. Resolving those tokens
into an access-controlled image URL is not implemented.

## SIS2 Protocol Implementation

SIS2 measures protocol overhead for the shared image metadata service and shows
how request deadlines and idempotent retries behave during failures. The
protocol test suite exercises both transports with the same cases.
[REST and gRPC integration tests](internal/transport/integration_test.go).

### Protocol choice

gRPC gives a typed, generated contract, binary Protobuf messages, status codes,
and deadline propagation. HTTP/2 multiplexes calls over a connection and compresses
headers. Those features fit frequent internal metadata calls. They do **not**
guarantee lower latency for every workload.

REST/JSON is easy to inspect and works directly in browsers. In the full SIS #1
system it remains a reasonable public API, while gRPC connects gateway and
services. WebSocket is useful for server push; for these request/response methods
we would have to design our own correlation, errors, deadlines and retry rules.
Raw HTTP/2 with JSON retains JSON payloads and requires separate API tooling.

### Idempotency: a retry must not duplicate a write

A key identifies **one logical operation**. Reuse it for retry attempts; generate
a new key for a new action. Send it as `Idempotency-Key` in REST, `idempotency-key`
in gRPC metadata, or `idempotency_key` in the request. Conflicting header/body keys
are rejected. Keys must be at most 200 bytes and should be unique across operations.

| Operation | Behavior |
|---|---|
| Create image / update caption | Key required |
| Create user / comment / share link | Key optional, but client retries only when provided |
| Like image | Unique `(image_id, user_id)` makes the effect naturally idempotent |
| Complete / delete | Repeating the action has no additional effect |
| Get / list | Read-only; safe to retry |

The server calculates SHA-256 of the method and deterministic Protobuf request.
The request includes the actor/owner fields. The demo's post-commit delay is
excluded because it is not business data. In one SQL transaction it:

1. Checks the key and its 24-hour expiry.
2. Returns the saved response for the same fingerprint, or rejects a different
   fingerprint with `INVALID_ARGUMENT` / HTTP 400.
3. Performs the business change and saves its serialized response.
4. Commits both together, then sends the response.

Concurrent PostgreSQL requests for the same key wait on its transaction lock,
then check the saved response. A request can also wait to borrow a connection
when the pool is full. Uncommitted work rolls back on failure. The server prunes
expired records hourly and also checks expiry on access. **After 24 hours, the
same key may create a new write.**

If the commit succeeds but the response is lost, the client cannot infer success
from the timeout. Retrying the **same key and request** finds the saved result and
returns the same image ID without another insert. Restarting the server preserves
that result because both records are durable. Only successful responses are cached.
Replay returns the original response snapshot, which can differ from the current
image after later updates.

Object storage and SQL are not one transaction. Uploads use deterministic keys
containing the content hash, so conflicting content cannot overwrite the first
object. Failure between the object upload and SQL commit can leave an orphan;
a production system needs reconciliation/cleanup.
A validated replay skips the object upload; conflicting saved requests are rejected
before storage writes. Concurrent first attempts may still upload the same
deterministic object key before SQL deduplication. Interrupted object downloads
abort the HTTP stream so clients detect incomplete transfers.

### Timeouts and retries

The shared client accepts a per-attempt timeout and maximum attempts. It creates
an overall deadline even if the caller forgot one. A caller's shorter deadline
always wins. With four attempts, backoff caps are 20, 40 and 80 ms:

```text
Create example: 4 × 300 ms + 20 + 40 + 80 ms = 1340 ms overall budget
Get example:    4 × 100 ms + 20 + 40 + 80 ms =  540 ms overall budget
```

These are maximum waiting budgets, not measured latency or a claim that p99
meets the SIS #1 target under production load. The benchmark defaults to the
same 300 ms timeout for both protocols; `-timeout 100ms` changes it.

Each retry sleeps uniformly in `[0, min(20ms × 2^attempt, 200ms)]` (full jitter).
Only `UNAVAILABLE`, `ABORTED`, `RESOURCE_EXHAUSTED`, and per-attempt
`DEADLINE_EXCEEDED` are retryable, and only while the operation's overall deadline
allows it. REST errors carry the corresponding code in JSON; 502/503/504 and 429
from an upstream are mapped too. Validation, missing records, conflicts and
precondition failures are not retried. Unsafe writes without keys get one attempt.

SQL calls and injected delays respect context cancellation. Cancellation before
commit can prevent a write. Cancellation **after** commit cannot undo it.
gRPC propagates the deadline; the REST client sends `X-Request-Timeout-Ms` so the
handler gets an equivalent context deadline. HTTP read/header/write/idle timeouts
also bound connection handling, but are not substitutes for handler cancellation.

The custom client wrapper keeps this policy visible and shared across protocols.
gRPC's built-in configurable retries are useful in larger clients, but enabling
both would obscure the attempt count. The benchmark disables configured gRPC
retries; gRPC can still transparently retry calls that did not reach application
execution. A fleet-wide retry token budget/circuit breaker is outside this prototype.
See the official [deadline](https://grpc.io/docs/guides/deadlines/) and
[retry](https://grpc.io/docs/guides/retry/) guides.

### REST routes and gRPC methods

| REST | gRPC |
|---|---|
| `POST /v1/users` | `CreateUser` |
| `POST /v1/images` | `CreateImage` |
| `POST /v1/images/{image_id}/complete` | `CompleteUpload` |
| `GET /v1/images/{image_id}` | `GetImage` |
| `PATCH /v1/images/{image_id}` | `UpdateImage` |
| `DELETE /v1/images/{image_id}` | `DeleteImage` |
| `GET /v1/users/{owner_id}/images?limit=20&cursor=...` | `ListUserImages` |
| `POST /v1/images/{image_id}/comments` | `CreateComment` |
| `POST /v1/images/{image_id}/likes` | `LikeImage` |
| `POST /v1/images/{image_id}/share-links` | `CreateShareLink` |
| `POST /v1/images/upload` (multipart) | REST-only byte upload |
| `GET /v1/objects/{key...}` | REST-only byte proxy |

JSON uses Protobuf JSON mapping with snake_case names. Its `int64` counters are
JSON strings, and default fields may be omitted. This is one JSON implementation,
not a measurement of every possible REST stack.

Quick reproducible upload demo (server required):

```sh
./scripts/demo-upload.sh
./scripts/demo-upload.sh                  # Same key: same image
./scripts/demo-upload.sh demo-upload-v2-1 changed-caption  # Conflicting key: HTTP 400
```

Example real upload (replace the image path):

```sh
curl --fail-with-body http://localhost:8080/v1/images/upload \
  -H 'Idempotency-Key: demo-upload-1' \
  -F 'owner_id=REPLACE_WITH_CREATED_USER_ID' -F 'caption=My first image' \
  -F 'image=@/path/to/photo.png'
```

It returns `image`, `object_key`, and `object_url`. Repeat unchanged with the same
key to obtain the same image. Use a new key for a different action. JPEG, PNG,
and WebP signatures are accepted; maximum image size is 16 MiB. Full image
integrity/security scanning is not implemented.

### Historical SIS #2 measurements (SQLite)

```sh
make bench
```

The saved table below is historical SQLite data. Current `make bench` requires
`DATABASE_URL` pointing at a dedicated PostgreSQL benchmark database and writes
new protocol results to `sis3/results/protocol/`, preserving `results/`.
It starts its own server on loopback ports **19090/18080**, applies migrations,
and creates fresh owners in that configured database; it does not reset the DB.
It verifies its child process using a readiness PID file and fails on startup errors.
This remains a small protocol experiment, separate from the SIS #3 tuning benchmark.
Server and client are separate
processes with `GOMAXPROCS=2`. Each normal configuration runs three times with
100 warmup and 2,000 measured calls. The report takes the median of each metric
across runs, not a pooled percentile. Each owner has 40 seeded `READY` images;
a list returns 20. Creates always use fresh keys, never an accidental replay.
Workloads are get, list, create, and a 90% get / 5% list / 5% create mix; captions
are 80 characters (typical) and 1,000 characters (edge). Concurrency is 1 or 16.

[Full measurements and environment](results/REPORT.md),
[raw CSV](results/raw.csv), [median CSV](results/summary.csv).

<!-- MEASURED_TABLE_START -->

Measured on the machine in `results/environment.txt`; typical 80-character captions.

| Workload | Clients | Protocol | p50 ms | p99 ms | RPS | Response body B |
|---|---:|---|---:|---:|---:|---:|
| get | 1 | grpc | 0.059 | 0.131 | 16353.500 | 209.000 |
| get | 1 | rest | 0.054 | 0.109 | 17867.100 | 295.000 |
| list | 1 | grpc | 0.094 | 0.198 | 10166.800 | 4304.000 |
| list | 1 | rest | 0.122 | 0.227 | 7726.900 | 5890.000 |
| create | 1 | grpc | 0.117 | 0.278 | 7137.000 | 191.000 |
| create | 1 | rest | 0.114 | 0.262 | 7389.600 | 262.000 |
| get | 16 | grpc | 0.209 | 0.930 | 61838.800 | 209.000 |
| get | 16 | rest | 0.210 | 1.136 | 56219.500 | 295.000 |
| list | 16 | grpc | 0.604 | 3.300 | 19352.200 | 4304.000 |
| list | 16 | rest | 0.783 | 4.201 | 15078.900 | 5890.000 |
| mix | 16 | grpc | 0.250 | 1.645 | 44687.200 | 412.900 |
| mix | 16 | rest | 0.273 | 1.928 | 38226.500 | 573.100 |

In this run, single-client Get p50 was **0.059 ms** for gRPC and **0.054 ms** for REST.
The 20-image list p50 was **0.094 ms** versus **0.122 ms**; the Protobuf response
body was about **26.9% smaller**. At 16 clients the mixed workload completed
**44,687 RPS** with gRPC versus **38,226 RPS** with REST.
These are observations, not universal protocol rankings. Single-client Create was close;
for 1,000-character captions the list-body saving shrank to **6.4%**,
consistent with caption text dominating both encodings.

The grpc response-loss trial completed **100 logical calls, 200 attempts, 100 retries, 0 errors**; p50 was **42.364 ms**.
The rest response-loss trial completed **100 logical calls, 200 attempts, 100 retries, 0 errors**; p50 was **42.001 ms**.
The deadline and backoff dominate recovery latency; idempotency protects the write's correctness.


<!-- MEASURED_TABLE_END -->

`body_*_bytes` counts actual JSON bodies or Protobuf message bytes. A REST GET
has zero request-body bytes because its parameters are in the URL.
`wire_*_bytes_per_op` wraps client `net.Conn` reads/writes, including HTTP headers,
HTTP/2 frames, gRPC framing/trailers and retry traffic. It excludes TCP/IP packet
headers, retransmissions, and TLS (all tests use cleartext with no compression).
Warmup traffic is excluded; tiny asynchronous HTTP/2 control frames near the
measurement boundary can add noise. Byte values are averages per logical call,
including retries; payload body counters include any received REST error bodies.
These are stream-byte counts, not packet-capture totals.

Latency measures the complete logical call, including failed attempts/backoff,
and includes both successes and failures; errors are reported separately. RPS is
completed logical calls per second, not network attempts. The response-loss trial
has one run of 100 calls: first attempt commits, then its response is delayed
past 30 ms; the retry replays immediately. This demonstrates recovery cost.

Limitations: small localhost dataset; short runs; shared laptop; closed-loop load
waits for responses, so it can hide queueing during stalls (**coordinated omission**).
An open-loop generator would keep scheduled arrivals and expose that queueing.
REST over HTTP/2, TLS, compression, independent arrival-rate tests, production
networks and large datasets are not measured, so this comparison does not isolate
HTTP/2 from Protobuf or establish production capacity. TLS costs would need to be
measured; they cannot simply be assumed equal across connection patterns.

### Fault demonstrations

```sh
# Start separately from any normal server using the same ports:
go run ./cmd/server -fail-after 1 -fault-method CreateImage
```

The first `CreateImage` commits, but returns an injected `UNAVAILABLE` / 503.
A keyed retry gets the saved result. `-fail-before N` rejects the first N matching
calls without executing them. `-delay 200ms -fault-method GetImage` adds a
cancellable delay before execution; a 100 ms attempt should time out. Fault
counters are shared by both listeners, and are reset by restarting the server.
The `response_delay_ms` request field is an additional **demo-only** post-commit
fault; remove/disable fault controls before exposing a production API.

```sh
# Normal server required; deliberately lose every first response by timeout:
go run ./cmd/benchmark -protocol grpc -workload response-loss -timeout 30ms -n 100
# Same scenario using REST:
go run ./cmd/benchmark -protocol rest -workload response-loss -timeout 30ms -n 100
```

## Checks and compatibility

`go test -race ./...` covers persistence/restart, 50 concurrent duplicates,
conflicting keys, key expiry, transaction rollback, response loss, context
cancellation, retry exhaustion, unsafe-write retry prevention, pagination,
state transitions, social counters, upload replay and local object integrity.
`go vet ./...` checks suspicious Go usage.

`make proto` regenerates the contract with pinned Go plugins; it requires `protoc`
on PATH or `.tools/protoc/bin/protoc`. Regenerate instead of editing `.pb.go`.
The former handwritten JSON codec/types were replaced by generated bindings.
PostgreSQL schema changes use the versioned migration files described above.
Historical SQLite data is not migrated by this implementation.

## Optional load testing and monitoring

Prometheus, Grafana and a k6 REST/gRPC workload are available as an additional
demo. Start the API with `go run ./cmd/server -metrics-addr :9095`, then run
`make monitoring-up`, followed by `make load-rest` or `make load-grpc`.
[Grafana](http://localhost:3000/d/sis2-service) uses `admin` / `sis2admin`.
Dashboard configuration lives in `monitoring/`; the load workload is in `scripts/k6.js`.
Metrics are disabled by default so `make bench` keeps its controlled setup.
