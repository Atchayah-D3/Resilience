#!/usr/bin/env bash
# One run on the laptop model (docker/sim/README.md), following the per-run checklist of
# features/README.md section 4:
#   docker/sim/run.sh off|on  smoke|ramp|spike|soak   [extra k6 args]
#   docker/sim/run.sh compare <R-ON run> <R-OFF run>
# Env: STEPS STEP_HOLD STEP_RAMP SETTLE TARGET_RATE SPIKE_RATE SPIKE_HOLD SMOKE_RATE SMOKE_DURATION
#      PRE_VUS MAX_VUS WARM_RATE (150) WARM_HOLD (45s) KEYS (/data/keys-10l.csv) AUDIT_LOG ('write, ddl') RUN (id) GENERATORS (1|2)
set -euo pipefail
KIT=$(cd "$(dirname "$0")/../.." && pwd); SIM="$KIT/docker/sim"
COMPOSE=(docker compose -f "$SIM/compose.yml" --env-file "$SIM/.env")
NET=rrb-sim_default
set -a; . "$SIM/.env"; set +a
export PGHOST=localhost PGUSER=postgres PGPASSWORD="$PG_SUPERUSER_PASSWORD"   # published sdb ports
MODE=${1:?usage: run.sh off|on <profile> | compare <A> <B>}; shift
if [[ "$MODE" == compare ]]; then
  exec docker run --rm -v "$KIT/results:/kit/results" rrb-kit:1.0.0 compare "$@"
fi
PROFILE=${1:?profile}; shift || true
case "$MODE" in off) DB=rrb_off; AUDIT=off; LABEL=R-OFF ;; on) DB=rrb_on; AUDIT=on; LABEL=R-ON ;;
  *) echo "mode must be off|on|compare" >&2; exit 2 ;; esac
RUN=${RUN:-SIM-$LABEL-$PROFILE-$(date -u +%Y%m%dT%H%M%SZ)}
GENERATORS=${GENERATORS:-1}

"${COMPOSE[@]}" up -d sdb-primary sdb-replica >/dev/null 2>&1
until psql -p "$PRIMARY_PORT" -d postgres -Atc "select 1" >/dev/null 2>&1; do sleep 1; done
echo "== 1. nodes"; psql -p "$PRIMARY_PORT" -d postgres -Atc "select 'primary', not pg_is_in_recovery()"
psql -p "$REPLICA_PORT" -d postgres -Atc "select 'replica', pg_is_in_recovery()"
echo "== 2. sdbAudit $AUDIT"
PGPORT=$PRIMARY_PORT AUDIT_LOG="${AUDIT_LOG:-write, ddl}" "$KIT/features/set_audit.sh" "$AUDIT" | grep -E "sdbaudit.log =" || true
echo "== 3. partitions"; psql -p "$PRIMARY_PORT" -d $DB -qAtc "SELECT rrb.ensure_partitions(now(), 48)" >/dev/null
echo "== 4. reset pg_stat_statements"
for p in $PRIMARY_PORT $REPLICA_PORT; do psql -p $p -d $DB -qAtc "SELECT pg_stat_statements_reset()" >/dev/null; done
echo "== 5. (re)start pgbouncer + APIs on $DB, warm up, checkpoint"
DB_NAME=$DB "${COMPOSE[@]}" up -d --force-recreate pgbouncer-rw pgbouncer-ro api1 api2 >/dev/null 2>&1
DB_NAME=$DB "${COMPOSE[@]}" up -d haproxy >/dev/null 2>&1
for i in $(seq 120); do
  up=$(curl -s "localhost:8404/stats;csv" | awk -F, '$1=="api" && $2 ~ /^api/ && $18=="UP"' | wc -l)
  (( up == 2 )) && break; sleep 1; done
echo "   APIs up behind haproxy: $up/2"
KEYS=${KEYS:-/data/keys-10l.csv}
# warm-up: JIT-compile both JVMs and fill the caches (a fresh JVM needs ~1-2 min of real traffic)
WARM_RATE=${WARM_RATE:-150}
docker run --rm --network $NET -v "$KIT/load:/data" rrb-kit:1.0.0 k6 run -q -e PROFILE=ramp -e STEPS=$((WARM_RATE/3)),$WARM_RATE \
  -e STEP_HOLD=${WARM_HOLD:-45s} -e STEP_RAMP=10s -e SETTLE=0s -e STEP_STATS=0 -e PRE_VUS=300 -e MAX_VUS=2000 \
  -e BASE_URL=http://haproxy:8080 -e KEYS=$KEYS --no-thresholds load/k6/rrb_session.js >/dev/null 2>&1 \
  && echo "   warm-up done (to $WARM_RATE/s)" || echo "   warm-up had errors (continuing)"
# start from a quiet database: no pending checkpoint or autovacuum work from the load / warm-up
psql -p "$PRIMARY_PORT" -d $DB -qAtc "CHECKPOINT"; psql -p "$REPLICA_PORT" -d $DB -qAtc "CHECKPOINT" 2>/dev/null || true
for i in $(seq 120); do
  n=$(psql -p "$PRIMARY_PORT" -d postgres -Atc "select count(*) from pg_stat_activity where backend_type='autovacuum worker'")
  (( n == 0 )) && break; sleep 2; done
echo "   checkpoint done, autovacuum workers running: $n"
sleep 10
echo "== 6. run $RUN"
COMMON=(--init --network $NET --pid host -v "$KIT/results:/kit/results" -v "$KIT/load:/data"
        -e RUN=$RUN -e KEYS=$KEYS -e BASE_URL=http://haproxy:8080)
for v in STEPS STEP_HOLD STEP_RAMP SETTLE SPIKE_RATE SPIKE_RISE SPIKE_HOLD IDLE_RATE SMOKE_RATE SMOKE_DURATION PRE_VUS MAX_VUS NEW_CONN; do
  [[ -n "${!v:-}" ]] && COMMON+=(-e "$v=${!v}"); done
SEG=(); GENS=()
if (( GENERATORS > 1 )); then
  seq="0,$(seq -s, 1 $((GENERATORS-1)) | sed "s|\([0-9]*\)|\1/$GENERATORS|g"),1"
  for g in $(seq 2 $GENERATORS); do
    a=$((g-1)); b=$g; from="$a/$GENERATORS"; to=$([[ $g == $GENERATORS ]] && echo 1 || echo "$b/$GENERATORS")
    # run_test.sh on gen1 samples ${SAMPLER_LEAD:-6} s before starting k6; start the others to match
    docker run -d --name rrb-gen$g "${COMMON[@]}" -e NODE=gen$g --entrypoint sh rrb-kit:1.0.0 \
      -c 'sleep "$0"; exec kit "$@"' "$(( ${SAMPLER_LEAD:-6} + 2 ))" k6-node "$PROFILE" \
      --execution-segment "$from:$to" --execution-segment-sequence "$seq" "$@" >/dev/null
    GENS+=(rrb-gen$g)
  done
  SEG=(--execution-segment "0:1/$GENERATORS" --execution-segment-sequence "$seq")
fi
rc=0
docker run --rm "${COMMON[@]}" -e NODE=gen1 -e GEN_SAMPLER=1 \
  -e PGHOST=sdb-primary -e PGPORT=5432 -e PGDATABASE=$DB -e PGUSER=postgres -e PGPASSWORD="$PG_SUPERUSER_PASSWORD" \
  -e SAMPLERS="primary=;replica=host=sdb-replica" -e APPS=http://api1:8081,http://api2:8081 \
  -e POOLERS="rw=host=pgbouncer-rw port=6432 dbname=pgbouncer user=rrb_app password=$DB_PASSWORD;ro=host=pgbouncer-ro port=6432 dbname=pgbouncer user=rrb_app password=$DB_PASSWORD" \
  -e TARGET_RATE=${TARGET_RATE:-250} rrb-kit:1.0.0 "$PROFILE" "${SEG[@]}" "$@" || rc=$?
for g in "${GENS[@]}"; do docker wait $g >/dev/null; docker rm $g >/dev/null; done
if (( GENERATORS > 1 )); then   # report again now that every generator's files are in the run folder
  docker run --rm -v "$KIT/results:/kit/results" -e TARGET_RATE=${TARGET_RATE:-250} rrb-kit:1.0.0 analyze $RUN | tail -4
fi
echo "== 7. partitions after the run (DEFAULT must be 0)"
psql -p "$PRIMARY_PORT" -d $DB -Atc "SELECT * FROM rrb.check_partitions"
echo "report: $KIT/results/$RUN/report.html   (run_test.sh exit code $rc)"
