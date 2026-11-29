#!/usr/bin/env bash
# Format the NameNode. MASTER ONLY, ONCE. Re-formatting creates a new clusterID,
# so the DataNode directories on ALL laptops must be wiped as well
# (./cluster/wipe_datanode.sh on each worker) or DataNodes will refuse to register.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
load_this_host
[[ "$THIS_ROLE" == "master" ]] || die "format only on the master laptop ($MASTER_HOST)"

if [[ -d "$NL_HOME/data/namenode/current" ]]; then
  read -r -p "NameNode already formatted. Re-format and DELETE all HDFS data? [y/N] " a
  [[ "$a" == "y" ]] || exit 0
  rm -rf "$NL_HOME/data/namenode"/* "$NL_HOME/data/datanode"/*
fi
"$HADOOP_HOME/bin/hdfs" namenode -format -nonInteractive -force -clusterId newslens-cluster
info "NameNode formatted (clusterId=newslens-cluster). Now: ./cluster/start_node.sh"
