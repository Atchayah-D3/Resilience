#!/usr/bin/env bash
# Entry point of the rrb-kit image. First argument picks the job; everything else passes through.
#   smoke|ramp|spike [k6 args]   ./run_test.sh <profile>     (env as in run_test.sh)
#   k6-node <profile> [k6 args]  extra generator: load only, files into results/$RUN (needs RUN)
#   sampler --run <id> --name <n> [...]   analysis/sampler.py (DB servers, extra generators)
#   keys [gen_zipf_csv.py args]  key file, default out /data/keys.csv
#   analyze <run> | compare <runA> <runB> | index
#   sh | any other command       run it as is
set -euo pipefail
SELF=$(readlink -f "$0")
KIT=${KIT:-/kit}
cd "$KIT"
cmd=${1:-help}; shift || true
case "$cmd" in
  smoke|ramp|spike) exec ./run_test.sh "$cmd" "$@" ;;
  k6-node)
    : "${RUN:?set RUN to the same run id as the main generator}"
    OUT="$KIT/results" exec "$KIT/load/k6/run_k6.sh" "$@" ;;
  sampler) exec python3 analysis/sampler.py --results "$KIT/results" "$@" ;;
  keys)
    args=("$@"); [[ " $* " == *" --out "* ]] || args+=(--out "${KEYS:-/data/keys.csv}")
    exec python3 load/gen_zipf_csv.py "${args[@]}" ;;
  analyze) exec python3 analysis/analyze_run.py "$KIT/results/${1:?run id}" "${@:2}" ;;
  compare) exec python3 analysis/compare_runs.py "$KIT/results/${1:?run A}" "$KIT/results/${2:?run B}" "${@:3}" ;;
  index)   exec python3 analysis/build_index.py "$KIT/results" ;;
  help|-h|--help) sed -n '2,8p' "$SELF"; exit 0 ;;
  *) exec "$cmd" "$@" ;;
esac
