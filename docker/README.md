# Docker images for the real-load runs

Two images, built from the kit root:

| Image | Runs on | Contents |
|---|---|---|
| `rrb-api` | each app server | the API (Java 21, ZGC, heap = 75 % of `--memory`) |
| `rrb-kit` | load generators, DB servers (sampler), analysis | k6 2.4, psql 18, sysstat, python3 + numpy, `run_test.sh`, samplers, analysis, DB and feature scripts |

ShaktiDB, sdbPool and the load balancer are **not** in containers: they run as installed on the servers.

```bash
cd rrb-quickwin
docker build -t rrb-api:1.0.0 app
docker build -t rrb-kit:1.0.0 .
# push to your registry, or copy:  docker save rrb-api:1.0.0 | ssh appN docker load
```

**Always use `--network host`.** At 25K sessions/s (75K HTTP requests/s), Docker's bridge NAT adds latency
and conntrack load that would be measured as app or DB cost, and the samplers would report the
container's network instead of the host's. On generators and DB servers also use `--pid host`, so
`pidstat` and the run queue see the whole machine.

## 1. App servers (each)
```bash
cp docker/rrb.env.example rrb.env      # fill in sdbPool hosts, password, token secret (same secret on all servers)
docker run -d --name rrb-api --network host --restart unless-stopped \
  --memory 6g --ulimit nofile=1048576:1048576 --env-file rrb.env rrb-api:1.0.0
curl -s localhost:8081/actuator/health       # {"status":"UP",...}
```
Traffic on 8080 (behind the load balancer), metrics on 8081 (Prometheus and the samplers).
Restart all app servers before each measured run (feature checklist, `features/README.md` section 4):
`docker restart rrb-api`.

## 2. Key file (once, copy to every generator)
```bash
mkdir -p /srv/rrb/data
docker run --rm -v /srv/rrb/data:/data rrb-kit:1.0.0 keys --n 15000000 --rows 3000000 --s 0.7 --bad-pct 1
# -> /srv/rrb/data/keys.csv
```

## 3. One run
Same run id everywhere. Results land in `/srv/rrb/results/<run>/` on each machine.

**DB servers first** (host CPU / disk / network of the DB machine, DB counters, wait events):
```bash
RUN=R-ON-$(date -u +%Y%m%dT%H%MZ)     # choose it once, use it on every machine
# primary (also polls the app servers)
docker run -d --name rrb-sampler --init --network host --pid host -v /srv/rrb/results:/kit/results \
  -e PGHOST=localhost -e PGPORT=5432 -e PGUSER=rrb_monitor -e PGPASSWORD=<secret> -e PGDATABASE=rrb \
  rrb-kit:1.0.0 sampler --run $RUN --name primary --app http://app1:8081 --app http://app2:8081 ...
# replica: same command with --name replica and without --app
```

**Main generator** (load + the report; `SAMPLERS=none` because the DB servers sample themselves):
```bash
docker run --rm -it --init --network host --pid host \
  -v /srv/rrb/results:/kit/results -v /srv/rrb/data:/data \
  -e RUN=$RUN -e SAMPLERS=none -e BASE_URL=http://<lb> -e STEPS=5000,10000,15000,20000,25000,30000,35000 \
  -e PRE_VUS=4000 -e MAX_VUS=20000 \
  rrb-kit:1.0.0 ramp --execution-segment "0:1/4" --execution-segment-sequence "0,1/4,2/4,3/4,1"
```
**Other generators** (start within the same second, e.g. with `pssh`; nodes 2..4 use their own segment):
```bash
docker run --rm --init --network host --pid host -v /srv/rrb/results:/kit/results -v /srv/rrb/data:/data \
  -e RUN=$RUN -e BASE_URL=http://<lb> -e STEPS=... -e PRE_VUS=4000 -e MAX_VUS=20000 \
  rrb-kit:1.0.0 k6-node ramp --execution-segment "1/4:2/4" --execution-segment-sequence "0,1/4,2/4,3/4,1"
# generator CPU (run void above 70 %), in parallel on the same node:
docker run -d --name rrb-gen-sampler --init --network host --pid host -v /srv/rrb/results:/kit/results \
  rrb-kit:1.0.0 sampler --run $RUN --name gen2 --no-db
```

**After the load:** `docker stop rrb-sampler` (DB servers) and `docker stop rrb-gen-sampler`, copy every
machine's `/srv/rrb/results/$RUN/` into the main generator's run folder, then rebuild the report:
```bash
rsync -a db1:/srv/rrb/results/$RUN/ /srv/rrb/results/$RUN/      # repeat for db2, gen2..gen4
docker run --rm -v /srv/rrb/results:/kit/results rrb-kit:1.0.0 analyze $RUN
docker run --rm -v /srv/rrb/results:/kit/results rrb-kit:1.0.0 compare <R-ON run> <R-OFF run>
```

## Other commands in `rrb-kit`
| Command | Does |
|---|---|
| `smoke` / `ramp` / `spike` [k6 args] | `run_test.sh <profile>`; every `run_test.sh` / k6 env variable works with `-e` |
| `k6-node <profile>` [k6 args] | load only, into `results/$RUN` (extra generators) |
| `sampler ...` | `analysis/sampler.py` |
| `keys ...` | `load/gen_zipf_csv.py`, default output `/data/keys.csv` |
| `analyze <run>`, `compare <A> <B>`, `index` | report, ON vs OFF comparison, `results/index.html` |
| `psql ...`, `sh`, anything else | run as is (e.g. `features/set_audit.sh on`, `psql -f features/feature_status.sql`) |

JMeter is not in the image (`TOOL=jmeter` will not work there); k6 is the recommended tool.
Files written by the containers are owned by root on the host.

## Local trial (WSL + Docker Desktop, isolated test cluster on 5440/5441)
Docker Desktop's `--network host` is its own VM, not the WSL distro, so containers reach WSL at the
distro's eth0 address (`hostname -I`). The test cluster's `pg_hba.conf` allows the Docker gateway
`172.31.224.1/32`. Containers share the WSL kernel, so host CPU/disk metrics are the laptop's.
```bash
W=$(hostname -I | awk '{print $1}'); QW=/var/lib/postgresql/releasetesting/qw
docker network create rrb-net
docker run -d --name rrb-api --network rrb-net -p 8190:8080 -p 8191:8081 --memory 2g \
  -e DB_PRIMARY_HOST=$W -e DB_PRIMARY_PORT=5440 -e DB_REPLICA_ENABLED=true -e DB_REPLICA_HOST=$W -e DB_REPLICA_PORT=5441 \
  -e DB_NAME=rrb_off -e DB_USER=rrb_app -e DB_PASSWORD="$(cat $QW/app.pw)" rrb-api:1.0.0
docker run --rm --init --network rrb-net -v $PWD/results:/kit/results -v $PWD/load:/data \
  -e RUN=DOCKER-SMOKE-$(date -u +%Y%m%dT%H%M%SZ) -e KEYS=/data/keys-50k.csv \
  -e PGUSER=postgres -e PGHOST=$W -e PGPORT=5440 -e PGDATABASE=rrb_off \
  -e SAMPLERS="primary=;replica=port=5441" -e APPS=http://rrb-api:8081 -e BASE_URL=http://rrb-api:8080 \
  -e SMOKE_RATE=20 -e SMOKE_DURATION=60s -e TARGET_RATE=20 rrb-kit:1.0.0 smoke
```
Per-second rates in `metrics/app.csv` are per actual scrape interval (0.9–1.1 s in containers):
`sum(rate × interval)` equals the k6 request count; a plain sum of the rates is off by a few requests.
