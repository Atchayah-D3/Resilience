#!/bin/sh
# Copies one systemd unit's cgroup v2 CPU counters into node_exporter's text-file collector, every
# second (spec 015, NL-N-E01: Framework NL-N-02 asks for nr_throttled / throttled_usec to be exposed
# and alerted). Runs WITHOUT root: cpu.stat is readable by anyone; the output folder must be writable
# by the account running this. The file is written to a temporary name and then renamed, so
# node_exporter never reads half a file. When the unit is stopped (no cgroup) the file is removed, so
# Prometheus shows no series rather than old numbers.
#
#   cgroup-textfile.sh <unit> [<output folder>]
#   e.g. cgroup-textfile.sh shaktidb-resilience.service /var/lib/node_exporter/textfile
set -u
UNIT=${1:?usage: cgroup-textfile.sh <unit> [<output folder>]}
DIR=${2:-/var/lib/node_exporter/textfile}
OUT="$DIR/db_cgroup.prom"
TMP="$DIR/.db_cgroup.prom.$$"
trap 'rm -f "$TMP"' EXIT INT TERM

while :; do
    CG=$(systemctl show -p ControlGroup --value "$UNIT" 2>/dev/null)
    STAT="/sys/fs/cgroup$CG/cpu.stat"
    if [ -n "$CG" ] && [ -r "$STAT" ]; then
        awk -v unit="$UNIT" '
            $1 == "usage_usec"     { usage = $2 }
            $1 == "nr_periods"     { periods = $2 }
            $1 == "nr_throttled"   { throttled = $2 }
            $1 == "throttled_usec" { frozen = $2 }
            END {
                if (usage == "" || periods == "" || throttled == "" || frozen == "") exit 1
                l = "{unit=\"" unit "\"}"
                print "# HELP db_cgroup_cpu_usage_seconds_total CPU time used by the database unit (cpu.stat usage_usec)"
                print "# TYPE db_cgroup_cpu_usage_seconds_total counter"
                printf "db_cgroup_cpu_usage_seconds_total%s %.6f\n", l, usage / 1e6
                print "# HELP db_cgroup_cpu_periods_total CPU periods in which the unit had a quota and ran (nr_periods)"
                print "# TYPE db_cgroup_cpu_periods_total counter"
                printf "db_cgroup_cpu_periods_total%s %d\n", l, periods
                print "# HELP db_cgroup_cpu_throttled_periods_total periods the unit used up its quota and was frozen (nr_throttled)"
                print "# TYPE db_cgroup_cpu_throttled_periods_total counter"
                printf "db_cgroup_cpu_throttled_periods_total%s %d\n", l, throttled
                print "# HELP db_cgroup_cpu_throttled_seconds_total time the unit was frozen, summed over cores (throttled_usec)"
                print "# TYPE db_cgroup_cpu_throttled_seconds_total counter"
                printf "db_cgroup_cpu_throttled_seconds_total%s %.6f\n", l, frozen / 1e6
            }' "$STAT" > "$TMP" && mv -f "$TMP" "$OUT"
    else
        rm -f "$OUT"
    fi
    sleep 1
done
