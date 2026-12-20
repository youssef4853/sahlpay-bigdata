# SahlPay Big Data Project — BIBLE (what the PDF asks) + status

Source of truth: `D:\Movies\Projet SahlPay.pdf` (content copied in `results/project_pdf.txt`) and the checklist in `docs/REQUIREMENTS_CHECKLIST.md`.
Last verified from repo artifacts: 2026-12-16. **Docker Desktop was NOT reachable at verification time** (`dockerDesktopLinuxEngine` pipe missing), so “running now” could not be re-checked live; statuses below are based on saved artifacts/logs + MinIO contents previously observed.

**Legend**
- ✅ DONE = implemented AND executed with artifact/output present.
- 🟡 DONE (code/run) BUT EVIDENCE MISSING = works/ran in some form, but the PDF-required proof/screenshot/report text is not captured.
- ❌ NOT DONE = not executed / missing output / missing required proof.
- ⚠️ BLOCKED/AT RISK = known issue to fix before demo.

---

## 0. Deliverables (PDF §4.1) — the real “finished” definition

| # | Required deliverable | Status | Evidence / gap |
|---|---|---|---|
| D1 | Git repo (GitHub/GitLab) with `docker-compose.yml`, PySpark scripts/notebooks Parts 1–5, GraphFrames PySpark, GraphX Scala, `README.md` with launch + versions/deps | 🟡 | All code/files exist (`docker-compose.yml`, `spark/`, `graphframes/`, `graphx/`, `notebooks/`, `README.md`). **Gap:** working dir is not a git repo / not confirmed pushed to GitHub/GitLab. |
| D2 | Report PDF (<= 10 pages) answering theory questions + commenting experiments (all 6 parts) | ❌ | Only `reports/report_template.md` (template). No final PDF report. |
| D3 | Mandatory captures/proofs (see section “Evidence pack”) | ❌ | `reports/screenshots/` is empty. Some console/log artifacts exist in `results/` but not the required screenshots/proofs. |
| D4 | 10-min defense: demo streaming pipeline + graph analysis, then questions | ❌ | Not rehearsed/packaged. Demo steps exist in README but evidence not assembled. |

---

## 1. Part 1 — Cluster setup & positioning (§3.1)

| # | PDF asks | Status | Evidence / what’s missing |
|---|---|---|---|
| 1.1 | Deploy with Docker Compose: Kafka (KRaft), Spark Master + 2 Workers, MinIO, Jupyter | ✅ | `docker-compose.yml`. Live check earlier: `docker compose ps` showed kafka/minio/spark-master/2 workers/jupyter up. |
| 1.2 | Create MinIO bucket `lake` + Kafka topic `transactions` with **3 partitions** | ✅ | `kafka-topics --describe` showed `transactions` PartitionCount=3 (RF=1). `lake` bucket used (MinIO listings show bronze/silver/gold). |
| 1.3 | SparkSession connected to `spark://spark-master:7077`; print Spark version, master, appName, `sc.defaultParallelism` | ✅ | `results/part1_cluster.json`: version 3.5.3, master `spark://spark-master:7077`, app `SahlPay-Part1-ClusterCheck`, default_parallelism 2. |
| 1.4 | Report (<=1 page): role of Driver/Executors/Cluster Manager/SparkContext in this deployment + 2 MapReduce/Hadoop limits Spark fixes (related to this project) | ❌ | Report not written (template only). |
| 1.R | Expected: Spark Master UI (8080) shows 2 Workers active; MinIO console shows bucket `lake` | 🟡 | Confirmed live earlier (2 workers ALIVE). **Gap:** screenshot proof missing (`reports/screenshots/01_master_ui.png`, `02_minio_lake.png`). |

## 2. Part 2 — Batch Spark Core (RDD) (§3.2)

| # | PDF asks | Status | Evidence / what’s missing |
|---|---|---|---|
| 2.0 | Generate history: `producer.py --mode file --n 50000` -> `transactions_history.jsonl`, copy to `lake/bronze/history/` | ✅ | `data/transactions_history.jsonl` exists (11,664,655 bytes). Bronze history present (used by Part 3 -> silver history). |
| 2.1 | Load with `sc.textFile()` + parse (`json.loads`) | ✅ | `spark/batch/part2_rdd.py`; ran (log/json). |
| 2.2 | `filter` keep only `COMPLETED` | ✅ | In code + executed (`results/part2_rdd.json`). |
| 2.3 | `map + reduceByKey`: total amount per city | ✅ | Result in `results/part2_rdd.json`. |
| 2.4 | Average amount per tx per city (sum+count in one pass, reduceByKey/aggregateByKey) | ✅ | Result in `results/part2_rdd.json`. |
| 2.5 | Top 5 merchants by number of validated payments (takeOrdered/sortBy+take) | ✅ | Result in `results/part2_rdd.json`. |
| 2.6 | Show lineage `toDebugString()`; indicate transformations (lazy) vs actions | ✅ | In code/log (`results/part2_run.log`). |
| 2.7 | Report: DAG screenshot in Spark UI, number of stages, explain shuffle from reduceByKey, explain lineage fault tolerance | 🟡 | Stages/count captured in run artifacts; **Gap:** DAG/stages screenshots missing; report text not written. |
| 2.R | Expected: table total+avg per city, top 5 merchants, DAG capture | 🟡 | Tables computed (JSON). **Gap:** DAG capture missing. |

## 3. Part 3 — Spark SQL & DataFrames (§3.3)

| # | PDF asks | Status | Evidence / what’s missing |
|---|---|---|---|
| 3.1 | Read `transactions_history.jsonl` and `merchants.json` as DataFrames with explicit `StructType` (no inference) | ✅ | `spark/batch/part3_dataframe.py`, `spark/utils/schemas.py`; ran. |
| 3.2 | Redo Part 2 per-city amount with DataFrame API, then with SQL (`createOrReplaceTempView` + `spark.sql`) | ✅ | Ran; results in `results/part3_dataframe.json` / log. |
| 3.3 | Join P2M payments to `merchants` ref; amount collected by category and city | ✅ | Ran (results in JSON/log). |
| 3.4 | UDF `amount_band(amount_mad)` -> micro (<50), standard (50–2000), eleve (>2000). Compare with no-UDF `when/otherwise` and explain why second is faster | 🟡 | Implemented + benchmarked (`results/part3_dataframe.json` has timings). **Gap:** report explanation. |
| 3.5 | Write cleaned result to Parquet `lake/silver/transactions_history/` partitioned by `city` | ✅ | MinIO shows `silver/transactions_history/city=.../*.snappy.parquet` + `_SUCCESS`. |
| 3.6 | `explain(True)` on the join; identify logical plan, Catalyst optimized plan, physical join strategy (BroadcastHashJoin or SortMergeJoin) | 🟡 | Code prints/saves explain; **Gap:** captured `explain(True)` proof file/screenshot + report commentary. |
| 3.7 | Report: compare RDD vs DataFrame vs Dataset (typing, Catalyst/Tungsten) using measured times from Parts 2 & 3 | 🟡 | Times measured (part2/part3 JSON). **Gap:** written comparison in report. |
| 3.R | Expected: Parquet partitioned visible in MinIO, commented `explain(True)` | 🟡 | Parquet visible. **Gap:** commented explain capture. |

## 4. Part 4 — Structured Streaming from Kafka (§3.4)

| # | PDF asks | Status | Evidence / what’s missing |
|---|---|---|---|
| 4.0 | Run producer `--mode kafka --rate 20` | ✅ (was running) | Producer container was sending ~20/s (logs). Can be restarted. |
| 4.1 | Read topic `transactions` with `spark.readStream.format("kafka")` | ✅ | `spark/streaming/part4_streaming.py`; app `SahlPay-Part4-Streaming` was RUNNING (master UI). |
| 4.2 | Convert `value` to typed columns with `from_json` and Part 3 schema | ✅ | Implemented. |
| 4.3 | Display raw stream in console sink (`outputMode("append")`) | 🟡 | Implemented. **Gap:** screenshot/capture of several micro-batches. |
| 4.4 | In parallel write raw flux (JSON) to `lake/bronze/transactions_raw/` with dedicated checkpoint | ✅ | MinIO shows `bronze/transactions_raw/_spark_metadata/*` and checkpoint `checkpoints/part4_bronze/offsets/*` advancing (up to 57 observed). |
| 4.5 | Count transactions per city and status, console `outputMode("complete")` | 🟡 | Implemented. **Gap:** console capture. |
| 4.6 | Add 10-min watermark on `event_time`; explain with a log example what happens to an event arriving 15 min late | ❌ (proof missing) | Code supports it; `scripts/inject_late_event.py` exists. **Gap:** run the late-event injection and capture `[PROGRESS late_demo]` / log before & after (file `10_late_event.txt`). |
| 4.7 | Report: source->transformation->sink (infinite table), micro-batch vs continuous, 3 output modes (append/update/complete) | ❌ | Report not written. |
| 4.R | Expected: console captures with several successive micro-batches; JSON files in Bronze | 🟡 | Bronze JSON/metadata present. **Gap:** console micro-batch captures. |

## 5. Part 5 — Production pipeline Spark–Kafka (§3.5)

| # | PDF asks | Status | Evidence / what’s missing |
|---|---|---|---|
| 5.1 | Cleaning & dedup: `dropDuplicates(["tx_id","status"])` combined with watermark | ❌ (not executed) | Implemented in `spark/streaming/part5_pipeline.py`. No Part 5 run artifacts/outputs. |
| 5.2 | Enrichment: stream-static join with `merchants` + add `amount_band` | ❌ (not executed) | Implemented. |
| 5.3 | Silver sink: enriched stream to Parquet `lake/silver/transactions_clean/` partitioned by `city` and `date` | ❌ | **Missing in MinIO** (no `silver/transactions_clean/`). |
| 5.4a | Tumbling 10-min window per city: number of tx + total amount | ❌ | Implemented; no output. |
| 5.4b | Sliding 10-min window sliding every 5 min: rejection rate (REJECTED/total) | ❌ | Implemented; no output. |
| 5.4c | Session window (5-min inactivity) per `device_id`: session duration + number of tx per session | ❌ | Implemented; no output. |
| 5.5 | Gold sink: tumbling KPI to **Delta Lake** `lake/gold/kpi_city_10min/`, then batch read and show `DESCRIBE HISTORY` | ❌ | **Missing** (no `gold/kpi_city_10min/`). Need `part5_verify.py --history` proof. |
| 5.6 | Offsets/consumer groups: stop query, let producer run 2 min, restart; show resume at right offset via checkpoint (`checkpoints/.../offsets`). Compare with `kafka-consumer-groups.sh --describe` | ❌ | `scripts/recovery_demo.sh`, `scripts/mirror_offsets.py` exist. **No recovery proof captured.** |
| 5.7 | Report: explain exactly-once (replayable source, checkpoint, idempotent/transactional sink) and why console sink does not offer it | ❌ | Report not written. |
| 5.R | Expected: Delta Gold table queryable; proof of restart after stop with no loss/duplicate (count before/after) | ❌ | Missing. |

> ⚠️ Part 4 is currently the streaming job that was running and it uses the cluster cores. **Stop Part 4 before running Part 5** (or run on a free cluster) to avoid resource contention.

## 6. Part 6 — Graph analysis GraphX & GraphFrames (§3.6)

| # | PDF asks | Status | Evidence / what’s missing |
|---|---|---|---|
| 6.1 | From Silver, build vertices `wallets/devices/merchants` and edges `USES_DEVICE` (wallet->device), `PAYS` (wallet->merchant), `TRANSFERS_TO` (wallet->wallet), aggregated with count+total amount; stable IDs; exclude orphan edges | ✅ | `graphframes/graph_builder.py` ran. `results/part6_graph_build.json` shows vertices (wallet 2147, device 2098, merchant 300), edges (USES_DEVICE 2144, PAYS 8631, TRANSFERS_TO 4018), orphan_edges_excluded 0. Parquet in `lake/gold/graph/{vertices,edges}`. |
| 6.2 | GraphFrames (PySpark): load vertices/edges (id,src,dst) create `GraphFrame`; control counts by type and no orphan edges | ❌ (run failed) | `graphframes/graph_analysis.py` exists but last run exited `EXIT:1` (log `results/graph_analysis_run.log`; ends mid-run/no success marker). No graph-analysis metrics output confirmed. |
| 6.3 | Motifs with `find()`: shared devices ((a)-[]->(d); (b)-[]->(d)), transfer cycles ((a)->(b)->(c)->(a)), chains account->account->merchant. Degrees (in/out). Identify collector accounts (many incoming transfers) | ❌ | Depends on successful graph analysis/anomaly run. No captured motif output. |
| 6.4 | GraphX (Scala): export same tables to Parquet, assign unique numeric `VertexId` (Long), build `Graph(verticesRDD, edgesRDD)` with `org.apache.spark.graphx`. Compute `degrees`, `connectedComponents`, `pageRank` on transfer graph | ❌ | Scala code exists (`graphx/`). **No built jar** (`graphx/target/scala-2.12/*.jar` missing) and no GraphX run result. (Needs `sbt package` + `spark-submit --class SahlPayGraphX`.) |
| 6.5 | Compare analyses: compare degrees GraphX vs GraphFrames on same subgraph; comment API/result/time differences; interpret centrality as indicator, not proof of fraud | ❌ | `graphframes/compare_graphx_graphframes.py` exists; needs both outputs. No comparison artifact. |
| 6.6 | Identify anomalies: explicit thresholds (accounts per device, incoming transfers, component size, cycles); motivated list of unusual cases. Verify injected scenarios from producer.py are found separately and estimate false positives | ❌ | `graphframes/anomaly_detection.py` + `thresholds.json` exist but last run exited `EXIT:1` (`results/anomaly_run.log` is just the launch header). Missing `results/part6_anomalies.json` and anomaly list. |
| 6.7 | Restitution: write indicators/motifs to Parquet under `lake/gold/graph_analysis/` partitioned by anomaly type; visual representation of a suspicious subgraph; metrics for compliance dashboard | ❌ | No `lake/gold/graph_analysis/` outputs found; no `results/suspicious_subgraph.png`. |
| 6.8 | Report: vertex/edge schemas, captures of both analyses, results and limits; document compatible Spark/Scala/GraphFrames versions, GraphFrames package addition, GraphX Scala launch | ❌ | Report not written. |
| 6.R | Expected: two reproducible analyses (GraphFrames motifs+degrees; GraphX metrics+algos), motivated suspect list, commented comparison, Parquet exports + visualization | ❌ | Graph build only. Rest missing. |

## 7. Evidence pack (PDF §4.1 “Captures et preuves obligatoires”) — exact checklist

| # | Required proof | Status | Where to save |
|---|---|---|---|
| E1 | Spark Master UI with 2 Workers active | 🟡 (seen earlier, not captured) | `reports/screenshots/01_master_ui.png` |
| E2 | DAG and stages Spark UI (Parts 2 & 3) | ❌ | `reports/screenshots/04_dag_part2.png`, `04_stages_part2.png`, `05_dag_part3.png` |
| E3 | `explain(True)` output (Part 3) | 🟡 (generated) | `reports/screenshots/06_explain.txt` (or from results) |
| E4 | console sink with several micro-batches (Part 4) | ❌ | `reports/screenshots/08_console_batches.png` |
| E5 | `mc ls --recursive local/lake/` : Bronze, Silver and Gold layers | 🟡 (can be reproduced) | `reports/screenshots/11_mc_ls.txt` |
| E6 | `DESCRIBE HISTORY` on Delta Gold table | ❌ (Part 5 not run) | `reports/screenshots/12_delta_history.txt` |
| E7 | `kafka-consumer-groups.sh --describe` (Part 5) | ❌ | `reports/screenshots/14_consumer_groups.txt` |
| E8 | Part 6: graph model, GraphFrames motif (shared device or transfer cycle), a GraphX algorithm result, suspect list, degree comparison, Parquet exports | ❌ | `reports/screenshots/15-19_*` + files in results/lake |

Also nice-to-have (listed in `reports/evidence_checklist.md`): MinIO bucket screenshot, Part1 console, Silver history screenshot, Bronze screenshot, late-event log, recovery before/after, GraphX run capture.

---

## 8. Known blockers / risks (fix before demo)

1. **Docker Desktop not reachable right now** (`npipe:////./pipe/dockerDesktopLinuxEngine` missing). Start Docker Desktop before any run.
2. **Git Bash path rewrite** breaks `docker compose exec` container paths (`/opt/...` becomes `D:/Git/opt/...`). Use `MSYS_NO_PATHCONV=1` or `//opt/...` (e.g. `MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit ...`).
3. **Part 6 jobs previously exited EXIT:1** (`graph_analysis.py`, `anomaly_detection.py`). Must diagnose logs and rerun (likely GraphFrames/JAR/runtime or a data issue; confirm by re-running and reading the real error tail).
4. **Part 4 streaming job consumes cluster cores** (2/2 used when running). Stop Part 4 before Part 5/Part 6 batch runs to avoid starvation.
5. **GraphX jar not built** (`sbt package` not run) — needs sbt+JDK or the docker sbt image command from README.
6. **Repo not a git repo** here (`Is directory a git repo: no`) — PDF requires a Git dépôt.

---

## 9. What is “100% working” RIGHT NOW (safe to claim)

- Cluster config ready and was proven working: Spark 3.5.3 standalone master+2 workers, Kafka KRaft topic `transactions` (3 partitions), MinIO bucket `lake`. (Re-confirm by starting Docker.)
- Part 1 cluster check: ✅ passed (artifact).
- Part 2 RDD batch: ✅ ran and produced results.
- Part 3 DataFrame/SQL batch: ✅ ran, results produced, `lake/silver/transactions_history/` partitioned Parquet written.
- Producer + Part 4 streaming pipeline: ✅ ran (Bronze raw + checkpoints written). Code for watermark/late-demo exists.
- Graph build (Part 6.1): ✅ ran, vertices/edges Parquet in `lake/gold/graph/`, 0 orphan edges.

**Not 100% done:** Part 5 end-to-end, Part 6 analysis/anomaly/GraphX/comparison, and the whole evidence+report deliverable pack.

---

## 10. Ordered plan to reach 100% (do in this order)

1. **Start Docker Desktop**; confirm `docker compose ps` healthy and Master UI shows 2 workers. (Capture E1/E2-minio.)
2. **Capture missing easy proofs** from what already exists: `explain(True)`/Part3 evidence, `mc ls --recursive local/lake/` (E5), Silver/bronze screenshots. (No recompute.)
3. **Part 4 proof**: run producer + part4 (or confirm running), capture console micro-batches (E4) and run `python3 scripts/inject_late_event.py --bootstrap localhost:9094` to capture late-event/watermark proof.
4. **Part 5** (stop Part 4 first): run `spark/streaming/part5_pipeline.py`; verify `silver/transactions_clean/` + `gold/kpi_city_10min/` (Delta); run `part5_verify.py --history` (E6); run `scripts/recovery_demo.sh` for stop/2-min/restart + offsets + `kafka-consumer-groups.sh --describe` (E7).
5. **Part 6**: diagnose/fix the two `EXIT:1` runs (re-run with `MSYS_NO_PATHCONV=1 ... //opt/spark/bin/spark-submit`), produce graph_analysis + anomaly outputs + `part6_anomalies.json` + `suspicious_subgraph.png` + `lake/gold/graph_analysis/`.
6. **GraphX**: build jar (`sbt package` or docker sbt), run `SahlPayGraphX`, then run `compare_graphx_graphframes.py`; capture result (E8).
7. **Report**: fill `reports/report_template.md` -> export PDF <=10 pages (theory + experiments + measured numbers). Include all mandatory proofs.
8. **Package deliverable**: init git repo, commit, push to GitHub/GitLab; verify README launch/versions; rehearse 10-min demo.

## 11. Quick commands (Git-Bash safe) — reference

```bash
# status
docker compose ps
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master curl -s http://localhost:8080/json/

# Part 5 (after stopping Part 4)
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  /opt/sahlpay/spark/streaming/part5_pipeline.py --starting earliest --trigger-seconds 10

# verify + history
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  /opt/sahlpay/spark/streaming/part5_verify.py --label check --history

# recovery proof
bash scripts/recovery_demo.sh

# Part 6
MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  /opt/sahlpay/graphframes/graph_analysis.py
GROUND_TRUTH=/opt/sahlpay/data/ground_truth.json MSYS_NO_PATHCONV=1 docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  /opt/sahlpay/graphframes/anomaly_detection.py --truth /opt/sahlpay/data/ground_truth.json

# evidence
docker compose run --rm --entrypoint mc minio-init ls --recursive local/lake/ > reports/screenshots/11_mc_ls.txt
```

> Rule: never claim a figure/screenshot you didn’t produce from your own run. Mark anything not executed as such in the report.## Live check (2026-12-16, Docker restarted)

- `docker compose up -d`: stack started OK (kafka/minio/spark-master/2 workers/jupyter up; kafka healthy).
- Spark master: `spark://spark-master:7077`, **2 workers ALIVE** (1 core each, 1024 MB each), `coresused=0` at check.
- Kafka topic: `transactions` PartitionCount=3, RF=1, leader/ISR ok.
- MinIO `lake/` contents confirmed (saved to `reports/screenshots/11_mc_ls.txt`): has `bronze/history/transactions_history.jsonl`, `bronze/reference/merchants.json`, `bronze/transactions_raw/*`, `silver/transactions_history/*` (partitioned by city), `gold/graph/*`, `gold/graph_metrics/*`, `checkpoints/part4_bronze/*`.
- Confirmed MISSING in MinIO: `silver/transactions_clean/` (empty/missing), `gold/kpi_city_10min/` (empty/missing), `gold/graph_analysis/` (empty/missing). => Part 5 not run; Part 6 anomaly outputs not produced.
- Producer started (`docker compose up -d producer`).
- Attempted to rerun `graphframes/graph_analysis.py` but WSL/Docker Desktop hit an error (`wsl-bootstrap exit status 135 / WSL ExecError`) during the session; rerun result not confirmed. Treat Part 6 graph_analysis/anomaly as **not completed** until a clean rerun succeeds.
- Note: previous `results/anomaly_run.log` contains `service "spark-master" is not running` (failed run). Previous graph_analysis run ended mid-job (no success artifact).


## Progress update (2026-12-16, live run)
- Docker/cluster back up: 2 workers ALIVE, topic 3 partitions.
- Saved eports/screenshots/06_explain.txt (Part 3 explain extract) and eports/screenshots/11_mc_ls.txt.
- ? graphframes/anomaly_detection.py COMPLETED (exit 0): saved esults/part6_anomalies.json (4223 B) and esults/suspicious_subgraph.png (184129 B). MinIO has gold/graph_analysis/anomaly_type={shared_device,circular_transfer,collector,large_component} and gold/graph_analysis_metrics/.
- ? GraphX built (graphx/target/scala-2.12/sahlpay-graphx_2.12-1.0.0.jar, 18015 B) and ran (esults/graphx_run.log) showing degrees/PageRank/top components.
- ?? graphframes/graph_analysis.py ran but no clean completion marker; it produced gold/graph_metrics/graphframes_degrees/ but compare_graphx_graphframes.py failed with PATH_NOT_FOUND s3a://lake/gold/graph_metrics/graphframes_components => graph_analysis must be rerun to completion (when cores free).
- ?? Part 5 pipeline STARTED (SahlPay-Part5-Pipeline RUNNING) with producer running; waiting for silver/transactions_clean/ and gold/kpi_city_10min/ outputs to appear (background check pending).
- Still missing: Part 5 outputs+DESCRIBE HISTORY+recovery proof, graph_analysis clean completion + compare, Part 4 console/late-event proof, report PDF, full screenshots, git repo/push.

## Progress update (2026-12-16, later)
- ? esults/part5_verify.txt generated (DESCRIBE HISTORY shows Delta kpi_city_10min versions 0=WRITE, 1=MERGE; checkpoint offsets present). Copied to eports/screenshots/12_delta_history.txt.
- Part 5 pipeline produced outputs (silver/transactions_clean/ city partitions, gold/kpi_city_10min/_delta_log + parquet, device_sessions/, ejection_rate_sliding/) BUT the streaming run later crashed with UnknownHostException: kafka (DNS hiccup) � so Part 5 outputs exist, but the clean stop/restart recovery proof (scripted) is still pending.
- graphframes/graph_analysis.py rerun on cluster FAILED with executor lost (exit code 137 / FetchFailed) � likely memory pressure. Restarted in local mode (--master local[2]) (background). After it completes, must rerun compare_graphx_graphframes.py (compare previously failed because gold/graph_metrics/graphframes_components missing).
- GraphX jar/run done; anomaly outputs done.

Remaining (bible): finish graph_analysis+compare cleanly; Part 5 recovery proof (scripts/recovery_demo.sh) + consumer-groups/offset evidence; Part 4 console micro-batch + late-event proof; report PDF + mandatory screenshots; git repo/push.
