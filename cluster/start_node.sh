#!/usr/bin/env bash
# Start the daemons for THIS laptop. Run on every laptop (master first).
#   master : NameNode, DataNode, Spark Master, Spark Worker, History Server
#   worker : DataNode, Spark Worker
# No passwordless SSH is needed: every laptop starts its own daemons.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
load_this_host
# shellcheck disable=SC1091
source "$NL_HOME/env.sh"

HDFS="$HADOOP_HOME/bin/hdfs"
MASTER_URL="spark://$MASTER_HOST:7077"

# Sanity: alias must resolve to the LAN IP, not loopback
resolved="$(awk -v h="$THIS_HOST" '$0 !~ /^#/ { for (i = 2; i <= NF; i++) if ($i == h) { print $1; exit } }' /etc/hosts)"
[[ -n "$resolved" ]] || die "$THIS_HOST is not in /etc/hosts — run: sudo ./cluster/update_hosts.sh"
[[ "$resolved" != 127.* ]] || die "$THIS_HOST resolves to $resolved (loopback). Fix /etc/hosts."

if [[ "$THIS_ROLE" == "master" ]]; then
  [[ -d "$NL_HOME/data/namenode/current" ]] || die "NameNode not formatted — run ./cluster/format_hdfs.sh"
  info "starting NameNode";        "$HDFS" --daemon start namenode || true
  sleep 3
fi

info "starting DataNode";          "$HDFS" --daemon start datanode || true

if [[ "$THIS_ROLE" == "master" ]]; then
  info "starting Spark Master";    "$SPARK_HOME/sbin/start-master.sh"
  # wait for HDFS to leave safe mode, then make sure base dirs exist
  "$HDFS" dfsadmin -safemode wait || true
  "$HDFS" dfs -mkdir -p /spark-logs /newslens/raw /newslens/warehouse /newslens/models /newslens/stream
  info "starting History Server";  "$SPARK_HOME/sbin/start-history-server.sh" || true
fi

info "starting Spark Worker -> $MASTER_URL"
"$SPARK_HOME/sbin/start-worker.sh" "$MASTER_URL"

cat <<EOF

  NameNode UI    : http://$MASTER_HOST:9870
  Spark Master UI: http://$MASTER_HOST:8080
  History Server : http://$MASTER_HOST:18080
  This worker UI : http://$THIS_HOST:8081

  Tip: keep the laptop awake during jobs:  caffeinate -dimsu &   (macOS)
EOF
