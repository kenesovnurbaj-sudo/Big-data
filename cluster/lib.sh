#!/usr/bin/env bash
# Shared helpers for NewsLens cluster scripts. Sourced, never executed.

CLUSTER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$CLUSTER_DIR/.." && pwd)"

c_green=$'\033[32m'; c_red=$'\033[31m'; c_yel=$'\033[33m'; c_off=$'\033[0m'
info() { echo "${c_green}[newslens]${c_off} $*"; }
warn() { echo "${c_yel}[newslens WARN]${c_off} $*" >&2; }
die()  { echo "${c_red}[newslens ERROR]${c_off} $*" >&2; exit 1; }

load_cluster_env() {
  local f="$CLUSTER_DIR/cluster.env"
  [[ -f "$f" ]] || die "cluster/cluster.env not found. Run: cp cluster/cluster.env.example cluster/cluster.env and edit IPs."
  set -a
  # shellcheck disable=SC1090
  source "$f"
  set +a
  export HADOOP_HOME="$NL_HOME/hadoop"
  export SPARK_HOME="$NL_HOME/spark"
  export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
  export NL_VENV="$NL_HOME/venv"
}

# Which node is this laptop? Stored by setup_node.sh in $NL_HOME/this_host.
load_this_host() {
  if [[ -n "${1:-}" ]]; then
    THIS_HOST="$1"
  elif [[ -f "$NL_HOME/this_host" ]]; then
    THIS_HOST="$(cat "$NL_HOME/this_host")"
  else
    die "Unknown node role. Pass the hostname alias, e.g. nl-worker1"
  fi
  case "$THIS_HOST" in
    "$MASTER_HOST")  THIS_IP="$MASTER_IP"; THIS_ROLE=master ;;
    "$WORKER1_HOST") THIS_IP="$WORKER1_IP"; THIS_ROLE=worker ;;
    "$WORKER2_HOST") THIS_IP="$WORKER2_IP"; THIS_ROLE=worker ;;
    *) die "THIS_HOST=$THIS_HOST is not one of $MASTER_HOST / $WORKER1_HOST / $WORKER2_HOST" ;;
  esac
  export THIS_HOST THIS_IP THIS_ROLE
}

os_name() { uname -s; }

# Locate a JDK of the requested major version (default 11).
detect_java_home() {
  local major="${JAVA_MAJOR:-11}" jh=""
  if [[ "$(os_name)" == "Darwin" ]]; then
    jh="$(/usr/libexec/java_home -v "$major" 2>/dev/null || true)"
    if [[ -z "$jh" ]] && command -v brew >/dev/null 2>&1; then
      local p; p="$(brew --prefix "openjdk@$major" 2>/dev/null || true)"
      [[ -d "$p/libexec/openjdk.jdk/Contents/Home" ]] && jh="$p/libexec/openjdk.jdk/Contents/Home"
    fi
  else
    for d in /usr/lib/jvm/java-"$major"-openjdk-* /usr/lib/jvm/temurin-"$major"-* /usr/lib/jvm/java-"$major"-*; do
      [[ -x "$d/bin/java" ]] && { jh="$d"; break; }
    done
  fi
  [[ -n "$jh" && -x "$jh/bin/java" ]] || return 1
  echo "$jh"
}

# Render a template: replaces ${VAR} with the value of exported env var VAR.
render() {
  local src="$1" dst="$2"
  perl -pe 's/\$\{(\w+)\}/exists $ENV{$1} ? $ENV{$1} : $&/ge' "$src" > "$dst"
}

all_hosts() { echo "$MASTER_HOST $WORKER1_HOST $WORKER2_HOST"; }
