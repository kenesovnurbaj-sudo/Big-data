# Building the 3-laptop cluster

Goal: HDFS with 3 DataNodes (replication 3) + Spark standalone with 3 workers,
where each laptop is a real node. Plan **~1.5 hours** for the first setup; after
that, starting the cluster takes ~2 minutes.

```
            Wi-Fi hotspot / router (same subnet, no client isolation)
     ┌────────────────────┬────────────────────────┬────────────────────────┐
  nl-master (laptop 1)     nl-worker1 (laptop 2)     nl-worker2 (laptop 3)
  NameNode :9000 :9870     DataNode :9866 :9864      DataNode :9866 :9864
  DataNode :9866 :9864     Spark Worker :8081        Spark Worker :8081
  Spark Master :7077 :8080 executor (4 cores)        executor (4 cores)
  Spark Worker :8081
  driver :7078-7110, app :8501
```

## 0. Before you start — decide two things

1. **Network.** University Wi-Fi usually blocks laptop-to-laptop traffic ("client isolation").
   Use a **phone hotspot** or a cheap router; all 3 laptops on it. Test it first:
   `ping <other laptop IP>` must work in both directions. A hotspot is also what you take to the defense.
2. **Who is master.** The laptop with the most RAM (≥ 16 GB ideally) — it runs the NameNode,
   Spark Master, a worker *and* the driver/Streamlit.

Find each laptop's IP on the hotspot:
* macOS: `ipconfig getifaddr en0`
* Linux: `hostname -I`
* Windows (WSL2 mirrored mode, see §5): `ipconfig` in PowerShell → Wi-Fi IPv4

Write them into `cluster/cluster.env` (copy of `cluster.env.example`). **The same file on all three laptops**
(commit it to the repo or send it in the team chat).

## 1. Prerequisites per OS

| | macOS (Intel / Apple Silicon) | Ubuntu / Debian | Windows 10/11 |
|---|---|---|---|
| Java 11 | `brew install --cask temurin@11` | `sudo apt install openjdk-11-jdk-headless` | inside WSL2 Ubuntu, as Linux |
| tools | Xcode CLT (`xcode-select --install`), Homebrew | `sudo apt install curl perl netcat-openbsd` | see §5 |
| Python | installed by the setup script via `uv` (3.11) | same | same |

Disk: ~4 GB for software + up to ~6 GB HDFS data for the ×50 experiment.

## 2. Install (every laptop)

```bash
git clone <your repo> newslens && cd newslens
cp cluster/cluster.env.example cluster/cluster.env     # then edit IPs (or receive the team's file)
./cluster/setup_node.sh nl-master      # laptop 1
./cluster/setup_node.sh nl-worker1     # laptop 2
./cluster/setup_node.sh nl-worker2     # laptop 3
echo 'source /opt/newslens/env.sh' >> ~/.zshrc   # ~/.bashrc on Linux/WSL
source /opt/newslens/env.sh
```
The script (idempotent, safe to re-run):
* creates `/opt/newslens` (sudo once) — **the same path on every node**, because executors start Python by absolute path;
* downloads Hadoop 3.4.2, Spark 3.5.8 and the Iceberg runtime jar into it;
* creates `/opt/newslens/venv` with Python 3.11 and installs pyspark 3.5.8, pandas, pyarrow, torch, sentence-transformers…;
* pre-downloads the MiniLM model (executors load it from the local cache);
* renders `core-site.xml`, `hdfs-site.xml`, `spark-env.sh`, `spark-defaults.conf` for this node;
* adds the 3 aliases to `/etc/hosts`.

## 3. First start

```bash
# laptop 1 only, ONCE:
./cluster/format_hdfs.sh
# laptop 1, then laptops 2 and 3:
./cluster/start_node.sh
# laptop 1:
./cluster/check_cluster.sh --smoke
```
Expected: `live DataNodes: 3`, `alive Spark workers: 3, total cores: 12`, and the smoke test prints
tasks executed on `nl-master`, `nl-worker1`, `nl-worker2`.
Web UIs: NameNode http://nl-master:9870 · Spark http://nl-master:8080 · History http://nl-master:18080.

Keep laptops plugged in and awake during long jobs: `caffeinate -dimsu &` (macOS),
disable sleep in power settings (Windows/Linux).

## 4. Every following session

```bash
# IPs changed? edit cluster/cluster.env on all laptops, then on each:
sudo ./cluster/update_hosts.sh
# start (master first):
./cluster/start_node.sh
# stop at the end:
./cluster/stop_node.sh
```
Only `/etc/hosts` holds IPs — all configs use the aliases, so nothing else must be regenerated.
After changing resources in `cluster.env`, run `./cluster/render_configs.sh` and restart.

## 5. Windows laptop (WSL2)

Run the node inside WSL2 Ubuntu with **mirrored networking**, so WSL shares the Windows IP:
1. `C:\Users\<you>\.wslconfig`:
   ```ini
   [wsl2]
   networkingMode=mirrored
   memory=8GB
   ```
2. In WSL: `/etc/wsl.conf`
   ```ini
   [network]
   generateHosts = false
   ```
   then in PowerShell `wsl --shutdown` and reopen Ubuntu.
3. Allow inbound traffic to WSL (PowerShell as Administrator):
   ```powershell
   Set-NetFirewallHyperVVMSetting -Name '{40E0AC32-46A5-438A-A0B2-2B479E8F2E90}' -DefaultInboundAction Allow
   New-NetFirewallRule -DisplayName "NewsLens" -Direction Inbound -Protocol TCP -LocalPort 7077-7110,8080-8081,9000,9864-9870,18080,8501 -Action Allow
   ```
4. Clone the repo inside the WSL filesystem (`~/newslens`, not `/mnt/c/...`) and follow §2 as Linux.

## 6. Firewall on macOS

System Settings → Network → Firewall: either turn it off for the session (simplest on a private hotspot)
or allow incoming connections for `java` when macOS asks. Ports used: 7077-7110 (Spark master/driver/block
manager), 8080/8081 (UIs), 9000 (NameNode RPC), 9864/9866/9867 (DataNode), 9870 (NameNode UI), 18080, 8501.

## 7. Sizing (per laptop, `cluster.env`)

| RAM | WORKER_MEMORY | EXECUTOR_MEMORY | note |
|---|---|---|---|
| 8 GB | 4g | 3g | close browsers during embeddings (4 Python workers × ~400 MB) |
| 16 GB | 8g | 6g | default for the master |
| 32 GB | 12g | 10g | |

`WORKER_CORES=EXECUTOR_CORES=4` gives exactly one executor per laptop, which is what the
scaling experiment assumes ("1 / 2 / 3 executors" = "1 / 2 / 3 laptops").
All laptops should have the same `WORKER_CORES` for a clean comparison.

## 8. Fault-tolerance demo (impressive at the defense, 2 minutes)

```bash
make hdfs-report                      # every block has 3 replicas on 3 laptops
# laptop 3: ./cluster/stop_node.sh    (or just turn its Wi-Fi off)
hdfs dfs -cat /newslens/raw/ag_news/split=test/ag_news_test.csv | head -3   # still readable
# after ~90 s the NameNode UI shows 1 dead node; data stays available (2 replicas left)
# Spark: running jobs re-schedule the lost tasks on the remaining executors
# laptop 3: ./cluster/start_node.sh   → node re-joins, under-replicated blocks are restored
```

## 9. Troubleshooting

| Symptom | Cause → fix |
|---|---|
| `live DataNodes: 1` | worker can't reach `nl-master:9000` → `ping nl-master`, firewall, same network? Check `/opt/newslens/logs/hadoop/*datanode*.log` |
| DataNode log: `Incompatible clusterIDs` | NameNode was re-formatted → `./cluster/wipe_datanode.sh` on that laptop, start again |
| `nl-master resolves to 127.0.0.1` | an old `/etc/hosts` line → `sudo ./cluster/update_hosts.sh` (it removes such entries) |
| Spark UI shows workers but job hangs at "Initial job has not accepted any resources" | executors can't connect back to the driver → firewall on the master for ports 7078-7110 |
| `Python in worker has different version 3.12 than that in driver 3.11` | a node was set up without the script → re-run `setup_node.sh` on it |
| `ModuleNotFoundError: newslens` on executors | run jobs with `make …` (it ships the package zip); don't call `spark-submit` on a single file |
| Executors die with `OutOfMemory` during embeddings | lower `EXECUTOR_MEMORY`/`WORKER_CORES` on 8 GB laptops, or `python -m newslens.embed --batch-size 64` |
| Writes fail with `could only be written to 0 of the 1 minReplication nodes` | DataNodes registered but unreachable for data (port 9866) → check firewall on workers |
| Very slow everything | Wi-Fi: move closer to the hotspot, prefer 5 GHz; or connect laptops with Ethernet |
| NameNode in safe mode | wait 30 s after start; `hdfs dfsadmin -safemode leave` if a DataNode is permanently gone |

Logs: Hadoop `/opt/newslens/logs/hadoop/`, Spark daemons `/opt/newslens/logs/spark/`,
executors `/opt/newslens/data/spark-work/<app-id>/<executor>/stderr` (also in the Spark UI).

## Security note (for the report)
HDFS permissions are disabled and daemons listen on the LAN without authentication (no Kerberos/TLS),
which is acceptable only on an isolated private hotspot. A production deployment would enable
Kerberos, HDFS permissions/ACLs, TLS for Spark RPC (`spark.authenticate`, `spark.ssl.*`) and a REST/Hive
catalog with access control. AG News contains public news text only (no personal data).
