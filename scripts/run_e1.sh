#!/usr/bin/env bash
# E1 - Scalability: one analysis (3B.1 seasonal precipitation), five runs.
#   local[1], local[2], local[4] on one year; then local[*] on 1, 2 and 3 years.
# Run from the repository root after `mvn clean package`. Times are appended to e1_results.txt;
# tasks and shuffle sizes are kept in the Spark event log (open them with the history server).
set -euo pipefail

JAR=target/wordcount-spark-1.0-SNAPSHOT-jar-with-dependencies.jar
COUNTRIES=data/country-list.txt
EVENT_LOG=/tmp/spark-events
mkdir -p "$EVENT_LOG"

run() {
  local master=$1 input=$2
  spark-submit --master "$master" --driver-memory 8g \
    --conf spark.eventLog.enabled=true --conf spark.eventLog.dir="file://$EVENT_LOG" \
    --class org.example.ExperimentE1 "$JAR" "$input" "$COUNTRIES" 2>/dev/null \
    | grep '^E1 ' | tee -a e1_results.txt
}

run 'local[1]' 'data/2022/*.csv'
run 'local[2]' 'data/2022/*.csv'
run 'local[4]' 'data/2022/*.csv'
run 'local[*]' 'data/2022/*.csv'
run 'local[*]' 'data/202[23]/*.csv'
run 'local[*]' 'data/202[234]/*.csv'

echo "Spark UI of past runs: \$SPARK_HOME/sbin/start-history-server.sh with"
echo "  spark.history.fs.logDirectory=file://$EVENT_LOG, then http://localhost:18080"
