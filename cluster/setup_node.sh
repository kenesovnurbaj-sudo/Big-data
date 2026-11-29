#!/usr/bin/env bash
# One-time installation of Hadoop + Spark + Iceberg + Python env on ONE laptop.
# Run on every laptop with its own alias:
#   ./cluster/setup_node.sh nl-master      (master laptop)
#   ./cluster/setup_node.sh nl-worker1     (worker laptop 1)
#   ./cluster/setup_node.sh nl-worker2     (worker laptop 2)
# Safe to re-run (idempotent). Needs internet access and sudo once (for /opt and /etc/hosts).
set -euo pipefail
source "$(dirname "$0")/lib.sh"
load_cluster_env
load_this_host "${1:-}"

info "Setting up $THIS_HOST ($THIS_ROLE, $THIS_IP) on $(os_name) $(uname -m)"

# ---------------------------------------------------------------- 1. Java
NL_JAVA_HOME="$(detect_java_home || true)"
if [[ -z "$NL_JAVA_HOME" ]]; then
  warn "JDK $JAVA_MAJOR not found."
  if [[ "$(os_name)" == "Darwin" ]]; then
    echo "  Install it:  brew install --cask temurin@$JAVA_MAJOR    (or: brew install openjdk@$JAVA_MAJOR)"
  else
    echo "  Install it:  sudo apt-get update && sudo apt-get install -y openjdk-$JAVA_MAJOR-jdk-headless"
  fi
  die "Re-run this script after installing Java $JAVA_MAJOR."
fi
export NL_JAVA_HOME
info "Java: $NL_JAVA_HOME"

for tool in curl tar perl; do command -v "$tool" >/dev/null || die "'$tool' is required"; done

# ---------------------------------------------------------- 2. /opt/newslens
if [[ ! -d "$NL_HOME" || ! -w "$NL_HOME" ]]; then
  info "Creating $NL_HOME (sudo)"
  sudo mkdir -p "$NL_HOME"
  sudo chown "$(id -u):$(id -g)" "$NL_HOME"
fi
mkdir -p "$NL_HOME"/{downloads,data/{namenode,datanode,tmp,spark-work},logs/{hadoop,spark},run}
echo "$THIS_HOST" > "$NL_HOME/this_host"

fetch() {  # fetch DEST URL [URL...] — first working mirror wins; resumes partial downloads
  local dst="$1"; shift
  if [[ -s "$dst" ]]; then info "cached: $(basename "$dst")"; return 0; fi
  local url attempt
  for url in "$@"; do
    for attempt in 1 2 3; do
      info "downloading $(basename "$dst") from ${url#https://}  (attempt $attempt)"
      # -C - : resume .part; abort if slower than 20 KB/s for 45 s (stalled Wi-Fi) and retry
      local rc=0
      curl -fL -C - --connect-timeout 20 --speed-limit 20000 --speed-time 45 \
           --progress-bar -o "$dst.part" "$url" || rc=$?
      if [[ $rc -eq 0 ]]; then mv "$dst.part" "$dst"; return 0; fi
      if [[ $rc -eq 22 ]]; then rm -f "$dst.part"; break; fi   # HTTP 404 etc. -> next mirror
      sleep 3                                                    # stalled / dropped -> resume
    done
    rm -f "$dst.part"
  done
  return 1
}

# --------------------------------------------------------------- 3. Hadoop
# "lean" tarball = same Hadoop without the ~500 MB AWS SDK bundle (not needed here).
# An already downloaded hadoop-$HADOOP_VERSION.tar.gz placed in $NL_HOME/downloads is reused.
HADOOP_TGZ="$NL_HOME/downloads/hadoop-$HADOOP_VERSION.tar.gz"
if [[ ! -s "$HADOOP_TGZ" ]]; then
  HADOOP_TGZ="$NL_HOME/downloads/hadoop-$HADOOP_VERSION-lean.tar.gz"
  H="hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION"
  fetch "$HADOOP_TGZ" "https://dlcdn.apache.org/$H-lean.tar.gz" "https://archive.apache.org/dist/$H-lean.tar.gz" \
    || { HADOOP_TGZ="$NL_HOME/downloads/hadoop-$HADOOP_VERSION.tar.gz"
         fetch "$HADOOP_TGZ" "https://dlcdn.apache.org/$H.tar.gz" "https://archive.apache.org/dist/$H.tar.gz"; } \
    || die "Hadoop download failed — check the internet connection and re-run this script (it resumes)"
fi
if [[ ! -x "$NL_HOME/hadoop-$HADOOP_VERSION/bin/hdfs" ]]; then
  info "extracting Hadoop"
  rm -rf "$NL_HOME/.extract" && mkdir -p "$NL_HOME/.extract"
  tar -xzf "$HADOOP_TGZ" -C "$NL_HOME/.extract"
  rm -rf "$NL_HOME/hadoop-$HADOOP_VERSION"
  mv "$NL_HOME/.extract"/hadoop-* "$NL_HOME/hadoop-$HADOOP_VERSION"
  rm -rf "$NL_HOME/.extract"
fi
ln -sfn "$NL_HOME/hadoop-$HADOOP_VERSION" "$NL_HOME/hadoop"

# ---------------------------------------------------------------- 4. Spark
SPARK_DIST="spark-$SPARK_VERSION-bin-hadoop3"
SPARK_TGZ="$NL_HOME/downloads/$SPARK_DIST.tgz"
fetch "$SPARK_TGZ" "https://dlcdn.apache.org/spark/spark-$SPARK_VERSION/$SPARK_DIST.tgz" \
      "https://archive.apache.org/dist/spark/spark-$SPARK_VERSION/$SPARK_DIST.tgz" \
  || die "Spark download failed — check the internet connection and re-run this script (it resumes)"
if [[ ! -d "$NL_HOME/$SPARK_DIST" ]]; then
  info "extracting Spark"; tar -xzf "$SPARK_TGZ" -C "$NL_HOME"
fi
ln -sfn "$NL_HOME/$SPARK_DIST" "$NL_HOME/spark"

# ------------------------------------------------------ 5. Iceberg runtime
ICEBERG_JAR="iceberg-spark-runtime-3.5_2.12-$ICEBERG_VERSION.jar"
fetch "$NL_HOME/downloads/$ICEBERG_JAR" \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/$ICEBERG_VERSION/$ICEBERG_JAR" \
  || die "Iceberg jar download failed — re-run this script"
rm -f "$NL_HOME/spark/jars"/iceberg-spark-runtime-*.jar
cp "$NL_HOME/downloads/$ICEBERG_JAR" "$NL_HOME/spark/jars/"

# ------------------------------------------------------- 6. Python (venv)
if ! command -v uv >/dev/null 2>&1; then
  if [[ "$(os_name)" == "Darwin" ]] && command -v brew >/dev/null 2>&1; then
    info "installing uv via brew"; brew install uv
  else
    info "installing uv"; curl -LsSf https://astral.sh/uv/install.sh | sh
    export PATH="$HOME/.local/bin:$PATH"
  fi
fi
if [[ ! -x "$NL_HOME/venv/bin/python" ]]; then
  info "creating venv with Python $PYTHON_VERSION"
  uv venv --python "$PYTHON_VERSION" "$NL_HOME/venv"
fi
info "installing Python requirements (pyspark==$SPARK_VERSION, torch, sentence-transformers ...)"
uv pip install --python "$NL_HOME/venv/bin/python" -r "$REPO_DIR/requirements.txt" "pyspark==$SPARK_VERSION"
"$NL_HOME/venv/bin/python" - <<'PY'
import sys, pyspark, pandas, numpy, pyarrow
print(f"python {sys.version.split()[0]} | pyspark {pyspark.__version__} | pandas {pandas.__version__} | numpy {numpy.__version__} | pyarrow {pyarrow.__version__}")
PY

# ------------------------------------- 7. Pre-download the embedding model
info "pre-downloading sentence-transformers/all-MiniLM-L6-v2 (executors load it from the local cache)"
"$NL_HOME/venv/bin/python" -c "from sentence_transformers import SentenceTransformer as S; m=S('sentence-transformers/all-MiniLM-L6-v2'); print('embedding dim', m.get_sentence_embedding_dimension())" \
  || warn "model download failed — embed.py will fall back to Word2Vec unless fixed"

# ---------------------------------------------------- 8. configs + hosts
"$CLUSTER_DIR/render_configs.sh" "$THIS_HOST"
if ! grep -q ">>> newslens hosts >>>" /etc/hosts 2>/dev/null; then
  info "adding cluster aliases to /etc/hosts (sudo)"
  sudo "$CLUSTER_DIR/update_hosts.sh"
fi

info "Done. Next steps:"
echo "   1) echo 'source $NL_HOME/env.sh' >> ~/.zshrc && source $NL_HOME/env.sh"
if [[ "$THIS_ROLE" == "master" ]]; then
  echo "   2) ./cluster/format_hdfs.sh        (ONCE, master only)"
  echo "   3) ./cluster/start_node.sh         (then on each worker laptop too)"
  echo "   4) ./cluster/check_cluster.sh      (expects 3 live DataNodes, 3 Spark workers)"
else
  echo "   2) wait until the master is formatted and started, then: ./cluster/start_node.sh"
fi
