#!/usr/bin/env bash
# Delete this laptop's DataNode storage (needed after the NameNode was re-formatted:
# "Incompatible clusterIDs" in the DataNode log).
set -euo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
read -r -p "Delete $NL_HOME/data/datanode on this laptop? [y/N] " a
[[ "$a" == "y" ]] || exit 0
"$HADOOP_HOME/bin/hdfs" --daemon stop datanode 2>/dev/null || true
rm -rf "$NL_HOME/data/datanode"/*
info "DataNode storage wiped. Start again with ./cluster/start_node.sh"
