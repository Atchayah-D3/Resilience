#!/usr/bin/env bash
# Builds the two datasets on sdb-primary (the replica receives them by streaming):
#   rrb_off: heap tables                 rrb_on: TDE (tde_heap) tables + immutable rrb.result
#   docker/sim/load.sh [N=1000000]
# DROPS and re-creates both databases.
set -euo pipefail
SIM=$(cd "$(dirname "$0")" && pwd); KIT=$(cd "$SIM/../.." && pwd)
set -a; . "$SIM/.env"; set +a
N=${1:-1000000}
docker run --rm -i --network rrb-sim_default -e PGHOST=sdb-primary -e PGPORT=5432 -e PGUSER=postgres \
  -e PGPASSWORD="$PG_SUPERUSER_PASSWORD" -e APW="$DB_PASSWORD" -e N=$N -v rrb-sim_sdb-keyring:/keyring \
  --entrypoint bash rrb-kit:1.0.0 <<'IN'
set -euo pipefail
cd /kit/db
psql -X -qc "DROP DATABASE IF EXISTS rrb_off" -c "DROP DATABASE IF EXISTS rrb_on" -c "CREATE DATABASE rrb_off" -c "CREATE DATABASE rrb_on"
# TDE key: the keyring file lives on the volume shared by sdb-primary and sdb-replica
rm -f /keyring/rrb_on.per
psql -X -d rrb_on -v ON_ERROR_STOP=1 -qAt <<SQL
CREATE EXTENSION pg_tde;
SELECT pg_tde_add_database_key_provider_file('local-keyring', '/var/lib/shaktidb/keyring/rrb_on.per');
SELECT pg_tde_create_key_using_database_key_provider('rrb-key', 'local-keyring');
SELECT pg_tde_set_key_using_database_key_provider('rrb-key', 'local-keyring');
SQL
echo "== OFF"; PGDATABASE=rrb_off ./load_data.sh $N 202501 4 100000 | grep -E "^== (load took|finalize took)"
echo "== ON";  PGDATABASE=rrb_on TABLE_AM=tde_heap ./load_data.sh $N 202501 4 100000 | grep -E "^== (load took|finalize took)"
for db in rrb_off rrb_on; do
  psql -X -d $db -q -v app_password="'$APW'" -f 04_roles.sql
  psql -X -d $db -qc "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
done
psql -X -d rrb_on -v ON_ERROR_STOP=1 -q -f ../features/apply_immutable.sql >/dev/null
for db in rrb_off rrb_on; do
  echo "$db: candidates $(psql -X -d $db -Atc 'select count(*) from rrb.candidate'), access methods $(psql -X -d $db -Atc "select string_agg(distinct am.amname, ',') from pg_class c join pg_am am on am.oid=c.relam where c.relnamespace='rrb'::regnamespace and c.relkind='r'"), immutable result: $(psql -X -d $db -Atc "select count(*) > 0 from pg_attribute where attrelid='rrb.result'::regclass and attname='imtcrdt'")"
done
IN
