#!/usr/bin/env bash
# Stop every NewsLens daemon running on THIS laptop.
set -uo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
load_this_host
# shellcheck disable=SC1091
source "$NL_HOME/env.sh"

"$SPARK_HOME/sbin/stop-worker.sh" 2>/dev/null
if [[ "$THIS_ROLE" == "master" ]]; then
  "$SPARK_HOME/sbin/stop-history-server.sh" 2>/dev/null
  "$SPARK_HOME/sbin/stop-master.sh" 2>/dev/null
fi
"$HADOOP_HOME/bin/hdfs" --daemon stop datanode 2>/dev/null
[[ "$THIS_ROLE" == "master" ]] && "$HADOOP_HOME/bin/hdfs" --daemon stop namenode 2>/dev/null
info "stopped daemons on $THIS_HOST"
jps 2>/dev/null | grep -Ev "Jps|^$" || true
