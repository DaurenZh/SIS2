#!/bin/sh
set -eu

# The password is specific to this loopback-only Compose lab. pg_basebackup
# saves the passfile path in primary_conninfo for future WAL streaming.
passfile=/var/lib/postgresql/sis3-replica.pgpass
umask 077
printf '%s\n' 'postgres:5432:*:sis3_replication:sis3_replication_local' > "$passfile"
chown postgres:postgres "$passfile"
chmod 600 "$passfile"

if [ ! -f "$PGDATA/PG_VERSION" ]; then
    parent=$(dirname "$PGDATA")
    mkdir -p "$parent"
    chown postgres:postgres "$parent"
    staging=$(mktemp -d "$parent/basebackup.XXXXXX")
    trap 'rm -rf "$staging"' EXIT
    chown postgres:postgres "$staging"
    gosu postgres pg_basebackup -D "$staging" -R -X stream -c fast \
        -d "host=postgres port=5432 user=sis3_replication application_name=sis3_replica connect_timeout=5 passfile=$passfile"
    if [ -d "$PGDATA" ]; then
        rmdir "$PGDATA"
    fi
    mv "$staging" "$PGDATA"
    trap - EXIT
fi

# An unexpected or promoted data directory must never become a second primary.
if [ ! -f "$PGDATA/standby.signal" ]; then
    echo 'Replica volume does not contain a standby data directory.' >&2
    exit 1
fi
exec docker-entrypoint.sh postgres -c hot_standby=on -c listen_addresses='*'
