# Defense: 10-minute presentation + live demo

The syllabus requires that the demo shows the **working pipeline**, not only slides.
Long jobs (benchmark, embeddings) are run the day before; the demo re-runs the fast
stages live and shows the evidence of the long ones.

## Day before (≈ 2–3 h of machine time)
```bash
make check && make smoke
make pipeline                 # ~10–20 min on 3 laptops
make benchmark                # ~1–2 h (or make benchmark-quick)
make plots
```
Copy `results/figures/*.png` into the slides. Charge the laptops, bring the phone hotspot.

## 30 minutes before
```bash
./cluster/start_node.sh            # all 3 laptops, master first
./cluster/check_cluster.sh --smoke
make app                           # keep it open in the browser: http://nl-master:8501
```
Open tabs: NameNode UI (:9870 → Datanodes), Spark Master UI (:8080), Spark History (:18080).

## Run of show

| Time | Who | What (screen) |
|---|---|---|
| 0:00 | Speaker 1 | Problem (unlabeled streams, keyword-only search), dataset, objectives & targets |
| 1:30 | Speaker 1 | Architecture slide: Source → HDFS → Spark → Iceberg → AI → App, the 3-laptop cluster |
| 2:30 | Speaker 2 | **Live:** NameNode UI → 3 live DataNodes; Spark UI → 3 workers, 12 cores; `make smoke` output (tasks on all 3 laptops) |
| 3:30 | Speaker 2 | **Live:** `make ingest` block report — each block on 3 laptops; `make process` (≈1 min) while explaining cleaning / dedup / anti-join / broadcast join; show the job's stages and tasks in the Spark UI |
| 5:00 | Speaker 3 | **Live:** `make lakehouse` — MERGE, time travel, schema evolution, accidental DELETE + rollback |
| 6:30 | Speaker 3 | **App:** Classify "Apple announces a new artificial intelligence chip." → Sci/Tech; Search "AI chip": semantic finds GPU/Nvidia articles, keyword finds few/none |
| 7:30 | Speaker 1 | Results slides: accuracy, confusion matrix, Precision@5 semantic vs keyword, scaling & speed-up charts, baselines (pandas / Spark local / cluster) |
| 8:45 | Speaker 2 | (optional) fault tolerance: stop laptop 3, data still readable |
| 9:15 | All | Limitations, responsible AI & security notes, conclusions |

## Questions to be ready for
* Why is the speed-up below linear? (Wi-Fi shuffle cost, driver on the master laptop, fixed task overheads, Amdahl.)
* Why does ×1 barely benefit from 3 laptops while ×50 does? (Overheads dominate small data.)
* Why replication 3 with 3 nodes? What happens if a laptop dies? (Demo §8 in CLUSTER_SETUP.md.)
* Why Iceberg instead of plain Parquet folders? (atomic commits, snapshots, time travel, schema/partition evolution, MERGE.)
* Why HashingTF instead of CountVectorizer? (one pass, no vocabulary shuffle, fully parallel; collisions are rare with 2^18 buckets.)
* Why mapInPandas for embeddings and not a row UDF? (Arrow batches, model loaded once per worker, vectorised encoding.)
* How is the experiment reproducible? (MD5-verified input, deterministic perturbation, snapshot ids + Iceberg tags, every run logged in `lake.news.pipeline_runs`, fresh Spark app per benchmark configuration.)
* How do you avoid train/test leakage? (content-hash dedup + anti-join of train against test.)
