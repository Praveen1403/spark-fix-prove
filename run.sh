#!/bin/sh
# Runs inside the container: run.sh <job> <output> [--conf k=v ...]
# <job> is a name in jobs/, or a path without .py. Its .conf holds the old settings; a --conf given here wins over it.
set -eu
job=$1 out=$2
shift 2
case $job in */*) file=/work/$job ;; *) file=/work/jobs/$job ;; esac
logs=${EVENTLOG_DIR:-/work/results/eventlogs/$(basename "$job")}
mkdir -p "$logs"
# Spark lets only its own user read a log; on Linux that is not the user who runs this tool
trap 'chmod -R a+rX "$logs"' EXIT
/opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 2g \
  --properties-file "$file.conf" \
  --conf spark.ui.enabled=false \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=file:$logs" \
  --conf spark.eventLog.compress=false \
  --conf spark.eventLog.rolling.enabled=false \
  "$@" "$file.py" --output "$out"
