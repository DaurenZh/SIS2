#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

if [ "$#" -gt 1 ] || { [ "$#" -eq 1 ] && [ "$1" != '--reseed' ]; }; then
    echo 'Usage: sh scripts/sis3-replica-up.sh [--reseed]' >&2
    exit 2
fi

docker compose -f compose.postgres.yaml up -d --wait postgres
docker compose -f compose.postgres.yaml exec -T postgres psql -U sis3 -d postgres -v ON_ERROR_STOP=1 <<'SQL'
DO $setup$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sis3_replication') THEN
        CREATE ROLE sis3_replication LOGIN REPLICATION PASSWORD 'sis3_replication_local';
    END IF;
END
$setup$;
SQL
docker compose -f compose.postgres.yaml exec -T postgres sh -eu -c '
    hba=$(psql -U sis3 -d postgres -Atc "SHOW hba_file")
    entry="host replication sis3_replication samenet scram-sha-256"
    if ! grep -Fxq "$entry" "$hba"; then
        printf "\n%s\n" "$entry" >> "$hba"
    fi
    psql -U sis3 -d postgres -v ON_ERROR_STOP=1 -Atc "SELECT pg_reload_conf()"
'

if [ "${1:-}" = '--reseed' ]; then
    # Move the stopped standby aside so startup can take a fresh base backup.
    # Only the replica volume is mounted by this one-off container.
    docker compose -f compose.postgres.yaml -f compose.replica.yaml stop postgres-replica
    docker compose -f compose.postgres.yaml -f compose.replica.yaml run --rm --no-deps \
        --entrypoint /bin/sh postgres-replica -eu -c '
        if [ -f "$PGDATA/standby.signal" ]; then
            archive=$(mktemp -d "$(dirname "$PGDATA")/standby-archive.XXXXXX")
            mv "$PGDATA" "$archive/data"
            printf "Archived the old standby at %s\n" "$archive/data"
        elif [ -f "$PGDATA/PG_VERSION" ]; then
            echo "Expected a standby data directory. Leaving the existing data in place." >&2
            exit 1
        fi
    '
fi

docker compose -f compose.postgres.yaml -f compose.replica.yaml up -d \
    --wait --wait-timeout 180 postgres-replica
for attempt in $(seq 1 30); do
    state=$(docker compose -f compose.postgres.yaml exec -T postgres psql -U sis3 -d postgres -Atc \
        "SELECT state || ':' || sync_state FROM pg_stat_replication WHERE application_name = 'sis3_replica'")
    if [ "$state" = 'streaming:async' ]; then
        printf '%s\n' 'Standby on 127.0.0.1:15433 is streaming asynchronously.'
        exit 0
    fi
    sleep 1
done
echo 'Standby did not report asynchronous streaming in 30 seconds.' >&2
echo 'If the replica logs show a removed WAL segment, rerun with --reseed.' >&2
exit 1
