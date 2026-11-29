#!/usr/bin/env bash
# Health check of the 3-laptop cluster. Run on any laptop (most useful on master).
#   ./cluster/check_cluster.sh          network + HDFS + Spark checks
#   ./cluster/check_cluster.sh --smoke  also runs a distributed job that reports
#                                       which laptop executed each task
set -uo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
load_this_host
# shellcheck disable=SC1091
source "$NL_HOME/env.sh"

ok=0; bad=0
pass() { echo "  ${c_green}✔${c_off} $*"; ok=$((ok+1)); }
fail() { echo "  ${c_red}✘${c_off} $*"; bad=$((bad+1)); }

port_open() {  # host port
  if command -v nc >/dev/null 2>&1; then nc -z -w 2 "$1" "$2" >/dev/null 2>&1
  else (exec 3<>"/dev/tcp/$1/$2") >/dev/null 2>&1; fi
}

echo "== 1. Name resolution (/etc/hosts) on $THIS_HOST"
for h in $(all_hosts); do
  ip="$(awk -v h="$h" '$0 !~ /^#/ { for (i = 2; i <= NF; i++) if ($i == h) { print $1; exit } }' /etc/hosts)"
  if [[ -z "$ip" ]]; then fail "$h missing in /etc/hosts"
  elif [[ "$ip" == 127.* ]]; then fail "$h -> $ip (loopback!)"
  else pass "$h -> $ip"; fi
done

echo "== 2. Network reachability (ping + daemon ports)"
for h in $(all_hosts); do
  if ping -c 1 -W 2 "$h" >/dev/null 2>&1 || ping -c 1 -t 2 "$h" >/dev/null 2>&1; then pass "ping $h"
  else fail "ping $h (same Wi-Fi? client isolation? firewall?)"; fi
done
declare -a checks=(
  "$MASTER_HOST:9000:NameNode RPC" "$MASTER_HOST:9870:NameNode UI"
  "$MASTER_HOST:7077:Spark Master" "$MASTER_HOST:8080:Spark Master UI"
)
for h in $(all_hosts); do checks+=("$h:9866:DataNode data" "$h:8081:Spark Worker UI"); done
for c in "${checks[@]}"; do
  IFS=: read -r h p name <<<"$c"
  if port_open "$h" "$p"; then pass "$name  $h:$p"; else fail "$name  $h:$p not reachable"; fi
done

echo "== 3. HDFS"
report="$("$HADOOP_HOME/bin/hdfs" dfsadmin -report 2>/dev/null)"
live="$(echo "$report" | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p')"
if [[ "${live:-0}" -ge 3 ]]; then pass "live DataNodes: $live"; else fail "live DataNodes: ${live:-0} (expected 3)"; fi
echo "$report" | grep -E "^(Name|Hostname|DFS Remaining%):" | paste - - - | sed 's/^/     /'
"$HADOOP_HOME/bin/hdfs" dfsadmin -safemode get 2>/dev/null | grep -q "OFF" && pass "safe mode OFF" || fail "NameNode in safe mode"

echo "== 4. Spark standalone"
json="$(curl -s --max-time 3 "http://$MASTER_HOST:8080/json/" || true)"
if [[ -n "$json" ]]; then
  alive="$(printf '%s' "$json" | "$NL_HOME/venv/bin/python" -c 'import sys,json; d=json.load(sys.stdin); print(d.get("aliveworkers", len([w for w in d["workers"] if w["state"]=="ALIVE"])))')"
  cores="$(printf '%s' "$json" | "$NL_HOME/venv/bin/python" -c 'import sys,json; print(json.load(sys.stdin)["cores"])')"
  if [[ "${alive:-0}" -ge 3 ]]; then pass "alive Spark workers: $alive, total cores: $cores"
  else fail "alive Spark workers: ${alive:-0} (expected 3)"; fi
else
  fail "Spark Master UI not answering"
fi

echo "== 5. Local software"
"$NL_HOME/venv/bin/python" -c 'import sys,pyspark; print("     python", sys.version.split()[0], "| pyspark", pyspark.__version__)'
java -version 2>&1 | head -1 | sed 's/^/     /'
ls "$SPARK_HOME/jars" | grep -q iceberg-spark-runtime && pass "Iceberg runtime jar present" || fail "Iceberg jar missing in \$SPARK_HOME/jars"

if [[ "${1:-}" == "--smoke" ]]; then
  echo "== 6. Distributed smoke test"
  (cd "$REPO_DIR" && PYTHONPATH="$REPO_DIR/src" "$NL_HOME/venv/bin/python" -m newslens.smoke) && pass "smoke test" || fail "smoke test"
fi

echo
echo "passed: $ok   failed: $bad"
[[ $bad -eq 0 ]]
