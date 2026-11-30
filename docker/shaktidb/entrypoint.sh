#!/usr/bin/env bash
# ROLE=primary: initdb on first start (settings = the WSL test cluster's), then run.
# ROLE=replica: pg_basebackup from $PRIMARY_HOST on first start (streaming, slot $SLOT), then run.
# POSTGRES_PASSWORD: superuser password for network connections (scram); local socket = trust.
set -euo pipefail
ROLE=${ROLE:-primary}
: "${POSTGRES_PASSWORD:?set POSTGRES_PASSWORD}"
export PGPASSWORD=$POSTGRES_PASSWORD
if [[ ! -s "$PGDATA/PG_VERSION" ]]; then
  if [[ "$ROLE" == primary ]]; then
    pwf=$(mktemp); echo "$POSTGRES_PASSWORD" > "$pwf"
    initdb --no-ssl -U postgres --pwfile="$pwf" --auth-local=trust --auth-host=scram-sha-256 \
      -E UTF8 --locale=C.UTF-8 -D "$PGDATA" >/dev/null
    rm -f "$pwf"
    cat >> "$PGDATA/postgresql.conf" <<CONF
listen_addresses = '*'
max_connections = ${MAX_CONNECTIONS:-300}
shared_buffers = ${SHARED_BUFFERS:-128MB}
autovacuum_worker_slots = 16
max_prepared_transactions = 10
shared_preload_libraries = 'sdbaudit, pg_tde, sdb_immutable, pg_stat_statements'
logging_collector = on
log_directory = 'log'
log_filename = 'postgresql-%Y-%m-%d_%H%M%S.log'
track_io_timing = on
pg_stat_statements.max = 5000
pg_stat_statements.track = top
wal_level = replica
max_wal_senders = 10
hot_standby = on
CONF
    echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
    echo "host all all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
    echo "== primary initialised"
  else
    until pg_isready -q -h "${PRIMARY_HOST:?}" -p 5432; do sleep 1; done
    pg_basebackup -h "$PRIMARY_HOST" -p 5432 -U postgres -D "$PGDATA" -R -X stream -c fast \
      -C -S "${SLOT:-replica1}" 2>&1 || pg_basebackup -h "$PRIMARY_HOST" -p 5432 -U postgres -D "$PGDATA" \
      -R -X stream -c fast -S "${SLOT:-replica1}"
    chmod 700 "$PGDATA"
    echo "== replica cloned from $PRIMARY_HOST (slot ${SLOT:-replica1})"
  fi
fi
exec postgres -D "$PGDATA"
