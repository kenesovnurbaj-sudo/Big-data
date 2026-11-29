#!/usr/bin/env bash
# (Re)generate Hadoop/Spark config files for THIS laptop from cluster/cluster.env.
# Re-run after editing cluster.env (e.g. new resources). IP changes only need update_hosts.sh.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
load_this_host "${1:-}"

NL_JAVA_HOME="${NL_JAVA_HOME:-$(detect_java_home || true)}"
[[ -n "$NL_JAVA_HOME" ]] || die "JDK $JAVA_MAJOR not found"
export NL_JAVA_HOME

T="$CLUSTER_DIR/templates"
HC="$HADOOP_HOME/etc/hadoop"
SC="$SPARK_HOME/conf"
[[ -d "$HC" && -d "$SC" ]] || die "Hadoop/Spark not installed under $NL_HOME — run setup_node.sh first"

render "$T/core-site.xml"       "$HC/core-site.xml"
render "$T/hdfs-site.xml"       "$HC/hdfs-site.xml"
printf '%s\n' "$MASTER_HOST" "$WORKER1_HOST" "$WORKER2_HOST" > "$HC/workers"

# hadoop-env.sh: replace only our marked block, keep the distribution defaults
tmp="$(mktemp)"
sed '/# >>> newslens >>>/,/# <<< newslens <<</d' "$HC/hadoop-env.sh" > "$tmp"
render "$T/hadoop-env.block.sh" "$tmp.block"
cat "$tmp" "$tmp.block" > "$HC/hadoop-env.sh"
rm -f "$tmp" "$tmp.block"

render "$T/spark-env.sh"        "$SC/spark-env.sh"; chmod +x "$SC/spark-env.sh"
render "$T/spark-defaults.conf" "$SC/spark-defaults.conf"
printf '%s\n' "$MASTER_HOST" "$WORKER1_HOST" "$WORKER2_HOST" > "$SC/workers"
cp "$SC/log4j2.properties.template" "$SC/log4j2.properties" 2>/dev/null || true
# Quieter driver console: WARN instead of INFO
[[ -f "$SC/log4j2.properties" ]] && perl -pi -e 's/^rootLogger\.level = info/rootLogger.level = warn/' "$SC/log4j2.properties"

render "$T/env.sh" "$NL_HOME/env.sh"
info "configs rendered for $THIS_HOST -> $HC, $SC, $NL_HOME/env.sh"
