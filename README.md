# Image hosting — SIS #2 protocols and SIS #3 database tuning

This image hosting service implements part of the SIS1 design in Go, which was
approved in place of Java. SIS2 compares **gRPC/Protobuf over HTTP/2** with
**REST/JSON over HTTP/1.1** using the same business logic, timeout and retry
policy. SIS3 moves the metadata to PostgreSQL and measures database changes
with gRPC held constant. The saved SIS2 measurements use the earlier SQLite
implementation.

[Run and test](#run-and-test) · [SIS3 database tuning](#sis3-database-tuning) ·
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

## SIS3 Database Tuning

The assignment asks for a schema and indexes designed around the workload,
query plans from `EXPLAIN ANALYZE`, partitioning, read replicas, and connection
pooling. The p95/p99 comparisons below show how much each completed tuning
change helped and what PostgreSQL did differently.

[Schema](#postgresql-schema-and-indexes) · [Workload](#workload-and-seed-data) ·
[Baseline](#baseline-benchmark-and-query-plans) · [Cursor experiment](#cursor-predicate-experiment) ·
[Reproduction](#inspect-and-reproduce-sis3)

| Requirement | Status | Evidence or experiment |
|---|---|---|
| PostgreSQL schema and initial indexes | Implemented | Versioned schema, owner-list index, and concurrency tests |
| Baseline plans and p95/p99 | Measured | 48 trials on the seeded workload, including a 10,000-row cursor |
| Cursor predicate | Implemented and measured | 12 before/after pairs, for 24 trials with the original indexes and pool settings |
| Additional indexes | Planned | Test a `READY` partial owner index and an expiry index in separate experiments |
| Connection pooling | Implemented, tuning pending | Go limits open and idle connections. Measure pool sizes against the one-connection baseline |
| Table partitioning | Planned | Test hash partitioning of `likes` by `image_id` and check pruning in the plan |
| Read replica | Planned | Test asynchronous replication, lag, and which reads can use the replica |

Start with the [baseline report](sis3/results/baseline/REPORT.txt), then read
the [paired cursor report](sis3/results/cursor-predicate/REPORT.txt) for the
first before/after result.

### PostgreSQL Schema and Indexes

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

### Transactions and Migration Safety

Startup applies pending SQL files in filename order inside one transaction. A
transaction-level advisory lock prevents two server instances from applying
migrations concurrently. `schema_migrations` records the filename, SHA-256
checksum, and application time. Startup rejects an edited migration whose
checksum differs from the recorded value. [Migration runner](internal/database/database.go).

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

For direct Go commands, set the URLs explicitly:

```sh
export DATABASE_URL='postgres://sis3:sis3_local_password@127.0.0.1:15432/sis3?sslmode=disable'
export SIS3_TEST_DATABASE_URL="$DATABASE_URL"
go run ./cmd/migrate                 # safe to repeat; startup also applies pending files
go test -race -count=1 ./...         # includes PostgreSQL integration tests
go run ./cmd/server -db-max-open 1 -db-max-idle 1
```

These credentials are for the local course demo. The baseline has one pooled
connection. Integration tests configure eight to exercise concurrent requests.
`-db-max-open` caps open connections and `-db-max-idle` caps the idle connections
kept for reuse. Idle connections can expire after one minute, and connections
are rotated after five minutes. When the metrics listener is enabled, the server
exports the count and duration of pool waits and the numbers of open and in-use
connections. [Pool metrics](internal/observability/metrics.go).

`make check` uses the local test URL by default. Bare `go test` without
`SIS3_TEST_DATABASE_URL` skips database integration tests explicitly; setting an
unreachable URL fails them. Each test creates and drops its own random schema,
so it never resets the application's tables. The test user needs schema creation
permissions. Optional real MinIO tests additionally need `SIS2_TEST_MINIO_ENDPOINT`.
Applied migrations are immutable: add a new numbered SQL file for each later
schema change instead of editing `001_baseline.sql` after application.

### Workload and Seed Data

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
| `like-probe` | SQL lookup of one known image/user pair for a future partitioning comparison |

### Baseline Benchmark and Query Plans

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

The resulting `sis3/results/baseline/` contains:

- `REPORT.txt` and `summary.csv`: medians of each run's p95/p99 and throughput,
  not a percentile calculated by pooling different runs.
- `raw.csv`, `operations.csv`, and `trials/*/result.json`: individual repetitions,
  operation counts, failures, pool waits, sampled connection counts, and verified
  table growth including warmup. Pool metrics are collected consistently in all runs.
- `plans/*-query.json` and `plans/*.json`: exact SQL/parameters and PostgreSQL's
  `EXPLAIN (ANALYZE, BUFFERS, SETTINGS, FORMAT JSON)` output.
- `inspection.json`, `dataset.json`, and `experiment.json`: actual row counts,
  constraints/index evidence, storage sizes, server settings, environment,
  source hashes, timing controls and the completed trial matrix.

`EXPLAIN ANALYZE` executes the statement and records how PostgreSQL ran it.
`Index Cond` shows what the index can use to narrow the scan. `Filter` and
`Rows Removed by Filter` show rows examined and discarded after the scan found
them. `BUFFERS` shows block accesses, including shared hits and reads. The gRPC
latency also includes waiting for a Go pool connection, serialization, and
the client/server round trip. [PostgreSQL EXPLAIN guide](https://www.postgresql.org/docs/18/using-explain.html).

The server's hourly cleanup currently deletes all expired replay records in
one SQL statement. Its plan executes within a transaction that rolls back on a
disposable clone. The 500-key expiry candidate probe measures a bounded lookup
for a possible future cleanup change. [Baseline cleanup plan](sis3/results/baseline/plans/expiry_delete_all.json).

To understand the implementation, start with [workload.json](sis3/workload.json),
then [dataset.go](internal/lab/dataset.go) and [seed.go](internal/lab/seed.go).
[images.go](internal/query/images.go) shares the application's SQL with
[evidence.go](internal/lab/evidence.go), which verifies data and captures plans.
[dbbench](cmd/dbbench/main.go) defines requests, timing and nearest-rank
percentiles; [the runner](scripts/sis3-baseline.py) controls clones and processes.
This is a closed-loop laptop experiment: workers wait for replies, so it can
hide queueing during stalls. Fixed warmup does not establish that all data is
cached, and sampled connection peaks are not continuous maxima.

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

| Baseline plan | What PostgreSQL did | What the result motivates |
|---|---|---|
| [Image lookup](sis3/results/baseline/plans/image_lookup.json) | Primary-key index scan, one row | Keep as a control for query tuning |
| [First owner page](sis3/results/baseline/plans/owner_large_first.json) | Owner index scan, two rows filtered before it found 21 | Measure any additional gain from a `READY` partial index |
| [Deep cursor](sis3/results/baseline/plans/owner_deep_cursor.json) | Owner index scan, 11,111 rows filtered before it found 21 | Move the cursor boundary into the index condition |
| [Expired-key candidates](sis3/results/baseline/plans/expiry_candidates.json) | Parallel sequential scan and sort, then a limit of 500 | Test whether an expiry/key index can walk the matches in order |
| [Like-pair lookup](sis3/results/baseline/plans/like_pair_probe.json) | Index-only scan on `(image_id, user_id)` | Compare with the corresponding partition-local index after partitioning |

The list fetches 21 rows to decide whether to return a next cursor with the
20-item page. The expiry-candidate probe had a SQL-only p99 of 38.020 ms.
At 64 clients, median average pool wait per request was 16.326 ms for GET and
102.557 ms for the deep cursor. Pool wait is time spent waiting to borrow a
connection. The latter number reflects how long earlier requests held the
pool's single connection. [Baseline results CSV](sis3/results/baseline/summary.csv).

The measured source is archived in `sis3/results/baseline/source.tar.gz`, with
file hashes in `source-snapshot.json`. Extract it into a separate directory to
rebuild the baseline after the working project receives tuning changes.

### Cursor Predicate Experiment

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

[The paired runner](scripts/sis3-cursor.py) rebuilds the original server and
EXPLAIN tool from the frozen source, then compares them with the current query.
It verifies the single production change, keeps one identical load client,
checks schema/index equality after each server starts, and uses fresh seed
clones. Deep pagination runs at 1/16/64 clients, with unchanged GET at 16 clients
as an environmental control. Three paired repetitions alternate execution order.
The 24 trials each use a 10-second warmup and 30-second measurement. The paired
results live in `sis3/results/cursor-predicate/`.
Both variants use the original indexes and a pool size of one. See PostgreSQL's
[row-comparison semantics](https://www.postgresql.org/docs/18/functions-comparisons.html#ROW-WISE-COMPARISON).

The 24 trials completed 1,684,794 measured calls with zero errors and zero
retries. The table shows the median deep-page results across three repetitions.
[Paired report](sis3/results/cursor-predicate/REPORT.txt) · [Comparison CSV](sis3/results/cursor-predicate/comparison.csv).

| Clients | Before p95 ms | After p95 ms | Before p99 ms | After p99 ms |
|---|---:|---:|---:|---:|
| 1 | 1.923 | 0.418 | 2.179 | 0.624 |
| 16 | 76.821 | 12.723 | 119.122 | 19.346 |
| 64 | 302.603 | 54.698 | 479.905 | 83.847 |

At 16 clients, median throughput increased from 591 to 3,542 RPS (about 6×).
The median paired p99 reduction was 83.2%. GET served as the control and had
a 3.1% increase in median paired p99. The before column comes from fresh runs
of the original query alongside its replacement. That is why its 16-client
p99 is 119.122 ms here and 112.624 ms in the original baseline table.
[Per-pair measurements](sis3/results/cursor-predicate/paired.csv).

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

### Inspect and Reproduce SIS3

These commands show the saved results during the defense and complete without
starting a load test.

```sh
cat sis3/results/baseline/REPORT.txt
cat sis3/results/cursor-predicate/REPORT.txt
cat sis3/results/cursor-predicate/plan-comparison.json
```

From `SIS2/`, start the database and create or verify the seed. The lab uses a
separate database named `sis3_seed_v1`. Store this run's inspection under
`.tools/` to preserve the saved evidence. Close sessions connected to the
seed database before a benchmark so PostgreSQL can clone it.

```sh
make postgres-up
python3 scripts/sis3-baseline.py --phase seed --out .tools/sis3-seed
python3 scripts/sis3-cursor.py --out sis3/results/cursor-rerun
```

The cursor run takes about 16 minutes of warmup and measurement, plus cloning
and checks. Choose a fresh `--out` path on each run. The original baseline run
takes about 32 minutes plus overhead. To reproduce its original `OR` query,
run from a separate directory extracted from the saved source archive. The
command uses the default Compose project name `sis2` for the existing database.
Substitute your project name if you set one when starting PostgreSQL.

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

### Remaining SIS3 Experiments

- **Indexes.** Measure an index on `(expires_at, key)` for the expiry probe and a
  partial owner index for `READY` rows. Compare plan shape, p95/p99, index size,
  and write cost with the tuple predicate already in place.
- **Pool sizing.** Sweep the Go connection limit and compare both tail latency
  and pool wait time. The same database CPU and memory limits apply at each
  setting. A larger pool can reduce queueing and increase database contention.
- **Partitioning.** Use `image_id` for hash partitioning of `likes` so the
  `(image_id, user_id)` key still enforces uniqueness. Check whether PostgreSQL
  prunes unrelated partitions and measure lookup and insert cost. This splits
  a table within PostgreSQL, independently of the network partitions in CAP.
- **Replica reads.** Route writes, replays, and fresh reads through the primary.
  Test an asynchronous replica for lists that tolerate lag, including a write
  followed by a read before and after replay catches up. Record the replica's
  resource limits alongside any latency change.

## Implemented scope and SIS #1 mapping

```mermaid
flowchart LR
    G[Go client] -->|gRPC / HTTP2 / Protobuf| A[gRPC adapter]
    R[REST client] -->|HTTP1.1 / JSON| B[REST adapter]
    A --> S[Shared metadata service]
    B --> S
    S --> D[(PostgreSQL: metadata + idempotency)]
    U[Multipart upload client] --> H[REST upload handler]
    H --> S
    H --> M[(MinIO / S3 API)]
    M -->|Presigned GET URL| U
```

| SIS #1 component | Implemented here | Limit |
|---|---|---|
| Image metadata service | Create, complete upload, get, update caption, soft delete, cursor list | Reduced image model; no tags or variants |
| Interaction service | Users, comments, likes, share tokens and counters | Same process/database for a small project |
| DynamoDB / Cassandra | Real PostgreSQL transactions and persistent rows | One primary; one pooled connection in the baseline |
| S3 | Real MinIO object upload and presigned GET URL | One local MinIO instance, no production durability claim |
| Async image worker | Synchronous `PENDING -> READY` completion | Resizing, verification of supplied object keys, `PROCESSING` and `FAILED` are mocked/omitted |
| API gateway, CDN, Redis, auth | Omitted | No caching, access control, or geographic distribution |

The multipart endpoint proxies bytes through this service for a simple demo.
In SIS #1 the client uploads directly to S3 using a presigned **PUT** URL.
The implemented presigned **GET** URL is for downloads. Metadata benchmarks
exclude image-byte transfers and MinIO calls.

`CreateImage` makes `PENDING` metadata. Completion requires a nonempty object
key and changes it to `READY`; completion of `READY` is safe to repeat. Lists
return only `READY` images. Delete marks `DELETED`, hides it from reads/lists,
and prevents completion or updates from reviving it. Raw object bytes remain
until a future cleanup process removes them. `GetImage` also exposes pending
metadata; owner-only visibility is not enforced because auth is omitted.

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
