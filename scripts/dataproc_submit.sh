#!/usr/bin/env bash
# Run the pipeline on NYU Dataproc. Run from the repo root on the cluster's login node,
# after copying the repo there (data/raw included, or run stage 1 locally first and copy it).
#
#   scripts/dataproc_submit.sh <netid> [first_stage] [last_stage] [--h3-mode driver] [--skip-upload]
#
#   scripts/dataproc_submit.sh ab1234                    # upload data/raw, then stages 2-8
#   scripts/dataproc_submit.sh ab1234 5 8                # rerun stages 5-8 only
#   scripts/dataproc_submit.sh ab1234 --h3-mode driver   # h3 not installed on the executors
#
# Stage 1 (download) needs the internet and runs locally, not here: its output, data/raw, is
# uploaded to HDFS. The NetID fills in conf/dataproc.yaml (data_root and Hive database); the
# filled-in copy is written to conf/dataproc.<netid>.yaml and the original is left untouched.
# Extra spark-submit options can be passed through SPARK_SUBMIT_OPTS_EXTRA, e.g. an --archives
# environment with h3 (see README, "Running on NYU Dataproc").
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }
[ $# -ge 1 ] || usage
netid="$1"; shift
[[ "$netid" =~ ^[a-z]+[0-9]+$ ]] || { echo "not a NetID: $netid" >&2; exit 1; }

first=2; last=8; h3_mode=udf; upload=1; positional=()
while [ $# -gt 0 ]; do
  case "$1" in
    --h3-mode) h3_mode="$2"; shift 2 ;;
    --skip-upload) upload=0; shift ;;
    -h|--help) usage ;;
    *) positional+=("$1"); shift ;;
  esac
done
[ ${#positional[@]} -ge 1 ] && first="${positional[0]}"
[ ${#positional[@]} -ge 2 ] && last="${positional[1]}"
[ "$first" -ge 2 ] || { echo "stage 1 runs locally (./run_all.sh 1 1), not on Dataproc" >&2; exit 1; }
[[ "$h3_mode" =~ ^(udf|driver)$ ]] || { echo "--h3-mode must be udf or driver" >&2; exit 1; }

conf="conf/dataproc.${netid}.yaml"
sed "s/CHANGE_ME_NETID/${netid}/g" conf/dataproc.yaml > "$conf"
hdfs_root="/user/${netid}/lightsout"

if [ "$upload" = 1 ] && [ "$first" -le 2 ]; then
  [ -d data/raw/collisions ] && [ -d data/raw/complaints ] \
    || { echo "data/raw is missing: run stage 1 locally and copy data/raw here" >&2; exit 1; }
  echo "=== uploading data/raw to hdfs://${hdfs_root}/raw ==="
  hdfs dfs -mkdir -p "$hdfs_root"
  hdfs dfs -put -f data/raw "$hdfs_root/"
fi

(cd src && rm -f ../lightsout.zip && python3 -m zipfile -c ../lightsout.zip lightsout)  # no zip binary needed

for job in jobs/0[2-8]_*.py; do
  n="$(basename "$job" | cut -c2)"
  [ "$n" -ge "$first" ] && [ "$n" -le "$last" ] || continue
  args=(--conf "$conf")
  [ "$n" -ge 3 ] && [ "$n" -le 7 ] && args+=(--h3-mode "$h3_mode")
  echo "=== $job ${args[*]} ==="
  start=$SECONDS
  # shellcheck disable=SC2086
  spark-submit ${SPARK_SUBMIT_OPTS_EXTRA:-} --py-files lightsout.zip "$job" "${args[@]}"
  echo "=== $job took $((SECONDS - start)) s ==="
done
echo -e "done. Hive tables: database lightsout_${netid}. Example queries:
  spark-submit --py-files lightsout.zip scripts/run_hive_queries.py --conf $conf"
