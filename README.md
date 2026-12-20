# SahlPay.ma – Mobile Wallet Big Data Analytics & Fraud-Pattern Detection

Proof-of-concept analytics platform for a fictional Moroccan mobile wallet (P2M merchant payments by QR, P2P transfers).
It sits **next to** the transactional PostgreSQL database (it does not replace it): events flow
`producer → Kafka → Spark Structured Streaming → MinIO (Bronze/Silver/Gold) → GraphFrames / GraphX → compliance indicators`.

> **Honesty note.** This repository was developed in a sandbox **without Docker and without access to Maven Central**.
> What was actually executed there, and what you must run yourself on the cluster, is listed in
> [`docs/REQUIREMENTS_CHECKLIST.md`](docs/REQUIREMENTS_CHECKLIST.md). No performance figure, screenshot or
> Spark-UI value is pre-filled anywhere: everything quoted in your report must come from *your* runs.

## Architecture

```mermaid
flowchart LR
  P[producer.py<br/>seeded generator] -->|JSON, key=tx_id| K[(Kafka KRaft<br/>topic transactions<br/>3 partitions)]
  P -->|--mode file| H[transactions_history.jsonl]
  H --> B0[(MinIO lake/bronze/history)]
  K --> S4[Part 4<br/>Structured Streaming]
  K --> S5[Part 5<br/>production pipeline]
  S4 --> B1[(lake/bronze/transactions_raw<br/>JSON)]
  S5 --> SI[(lake/silver/transactions_clean<br/>Parquet city,date)]
  S5 --> G[(lake/gold/kpi_city_10min<br/>Delta)]
  B0 --> BATCH[Parts 2-3<br/>RDD / DataFrame / SQL]
  BATCH --> SH[(lake/silver/transactions_history<br/>Parquet city)]
  SH --> GB[graph_builder.py] --> GR[(lake/gold/graph<br/>vertices, edges)]
  GR --> GF[GraphFrames<br/>motifs, degrees]
  GR --> GX[GraphX Scala<br/>degrees, CC, PageRank]
  GF --> AN[anomaly_detection.py] --> GA[(lake/gold/graph_analysis<br/>partitioned by anomaly_type)]
  GX --> AN
  subgraph Spark standalone
    M[spark-master :8080] --- W1[worker-1] & W2[worker-2]
  end
```

## Technology versions (compatibility matrix)

| Component | Version | Why |
|---|---|---|
| Apache Spark | **3.5.3**, Scala **2.12** | assignment requires 3.5; 2.12 is the Scala line of Spark 3.5 builds |
| Java | 17 (image `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`) | supported by Spark 3.5 |
| Python | 3.10 (container) / 3.10-3.12 (tests) | PySpark 3.5 |
| Kafka | 3.8.0 (`apache/kafka`, **KRaft**, no ZooKeeper) | official image |
| Spark–Kafka connector | `spark-sql-kafka-0-10_2.12:3.5.3` + `kafka-clients 3.4.1` + `commons-pool2 2.11.1` | exact set required by Spark 3.5.3 |
| Hadoop S3A | `hadoop-aws 3.3.4` + `aws-java-sdk-bundle 1.12.262` | **must equal the Hadoop version bundled in Spark 3.5.3** |
| Delta Lake | `delta-spark_2.12 3.2.1` + `delta-storage 3.2.1` | Delta 3.2.x targets Spark 3.5.x |
| GraphFrames | `0.8.3-spark3.5-s_2.12` (spark-packages repo) | build for Spark 3.5 / Scala 2.12; Python package is inside the JAR (on `PYTHONPATH`) |
| GraphX | bundled with Spark 3.5.3 (`spark-graphx_2.12`) | `build.sbt`: Scala 2.12.18, sbt 1.9.9 |
| MinIO | `minio/minio:latest` + `minio/mc` | S3-compatible; pin a release tag for a frozen setup |

All jars are downloaded **at image build time** (`docker/spark/Dockerfile`), so jobs never need `--packages` at run time.
`scripts/verify_jars.sh` HEAD-checks every download URL before you build.

## Prerequisites
Docker ≥ 24 with Compose v2, ~6 GB free RAM for the stack (defaults: 2 workers × 1 core × 1 GB), Python ≥ 3.10 on the host
(only for the producer / tests), 5 GB disk. No GPU. Reduce `WORKER_CORES`, `WORKER_MEMORY`, `SPARK_EXECUTOR_MEMORY` in `.env` on small machines.

## Installation & startup (Part 1)
```bash
cp .env.example .env              # edit resource limits / ports if needed
mkdir -p data results
docker compose up -d --build      # kafka, kafka-init (topic), minio, minio-init (bucket), spark-master, 2 workers, jupyter
docker compose ps
```
| Service | URL |
|---|---|
| Spark Master UI (**2 workers must be ALIVE**) | http://localhost:8080 (worker UIs :8081, :8082) |
| MinIO console (login `.env` credentials, default minioadmin/minioadmin) | http://localhost:9001 (S3 API :9000) |
| Jupyter (token disabled, bound to localhost only) | http://localhost:8888 |
| Spark driver UI of a running job | http://localhost:4040 (job started in `spark-master`) |
| Kafka from the host | `localhost:9094`; inside Docker `kafka:9092` |

**Kafka topic** is created by `kafka-init` (`scripts/init_kafka.sh`): `transactions`, exactly 3 partitions (the script fails otherwise).
Check: `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic transactions`.
**MinIO bucket `lake`** is created by `minio-init` (`scripts/init_minio.sh`); re-run it any time: `docker compose run --rm minio-init`.

Cluster check (SparkSession on `spark://spark-master:7077`, prints version / master / appName / `sc.defaultParallelism`):
```bash
scripts/spark_submit.sh spark/batch/part1_cluster_check.py
```
Evidence: screenshot of http://localhost:8080 (2 Workers ALIVE) and of the MinIO console showing `lake`.

## Generate data
```bash
pip install -r producer/requirements.txt          # only needed for --mode kafka (confluent-kafka)
python3 producer/producer.py --mode file --n 50000 --out data/transactions_history.jsonl --truth-out data/ground_truth.json
docker compose run --rm minio-init                # copies it to lake/bronze/history/
python3 producer/producer.py --mode kafka --rate 20 --bootstrap localhost:9094    # real time (or: docker compose --profile producer up -d producer)
```
Options: `--seed`, `--late-rate` (5 %), `--duplicate-rate` (2 %), `--scenario-rate` (share of injected fraud-like transactions),
`--wallets`, `--duration`. Injected scenarios (all seeded and listed in `ground_truth.json`): 3 devices shared by 9 wallets,
3 transfer rings A→B→C→A, 3 collector accounts receiving many small transfers, plus ~3 % of organic wallet pairs sharing a phone (noise).
`merchants.json` (exactly 300 merchants, categories grocery / fuel / telecom / restaurant / pharmacy / e-commerce) is committed; `--gen-merchants` regenerates it.

## Parts 2 and 3 – batch (milestone 1)
```bash
scripts/spark_submit.sh spark/batch/part2_rdd.py        # add: "" --hold 180   to keep the app alive for UI screenshots
scripts/spark_submit.sh spark/batch/part3_dataframe.py
```
Part 2 prints lineage (`toDebugString`), tables and the number of **stages per job read from Spark's status tracker**; Part 3 prints the
DataFrame vs SQL results, UDF vs `when/otherwise` benchmark (cached data, 1× and 16× rows), `explain(True)` with BroadcastHashJoin
(default) and SortMergeJoin (broadcast disabled), then writes `lake/silver/transactions_history/` partitioned by `city`.
Measurements are saved in `results/part*_*.json`. For the Spark UI screenshots (DAG, stages) keep the application alive with the optional
arguments `<input path> --hold <seconds>`, then open http://localhost:4040 (Jobs → DAG Visualization, Stages):
```bash
scripts/spark_submit.sh spark/batch/part2_rdd.py s3a://lake/bronze/history/transactions_history.jsonl --hold 180
scripts/spark_submit.sh spark/batch/part3_dataframe.py s3a://lake/bronze/history/transactions_history.jsonl --hold 180
```

## Part 4 – Structured Streaming from Kafka
```bash
python3 producer/producer.py --mode kafka --rate 20 --bootstrap localhost:9094 &       # producer
scripts/spark_submit.sh spark/streaming/part4_streaming.py --starting latest --trigger-seconds 10
```
Starts four queries: raw console (append), Bronze JSON sink (own checkpoint `lake/checkpoints/part4_bronze`), city×status counts
(console, **complete**), and a watermarked window count (**update**) whose `[PROGRESS late_demo]` lines print watermark and
`numRowsDroppedByWatermark`. Late-event demonstration:
```bash
python3 scripts/inject_late_event.py --bootstrap localhost:9094     # a current event, then one 15 min older
```
Capture the progress lines before/after: they are the real evidence for "what happens to a 15-minute-late event".
Bronze files: `docker compose run --rm --entrypoint mc minio-init ls --recursive local/lake/bronze/transactions_raw/`.

## Part 5 – production pipeline (Silver, Gold Delta, recovery)
```bash
scripts/spark_submit.sh spark/streaming/part5_pipeline.py --starting earliest --trigger-seconds 10
```
Pipeline: Kafka → `from_json` (explicit schema) → validation → `withWatermark(10 min)` + `dropDuplicates(["tx_id","status"])`
→ stream-static join with `merchants` (+ `amount_band`, `date`) → **Silver** Parquet `city,date`; **tumbling** 10-min KPIs → **Gold Delta**
`lake/gold/kpi_city_10min` (foreachBatch `MERGE` on `window_start, city`); **sliding** 10/5-min rejection rate and **session windows**
(5-min gap, per device) → Parquet under `lake/gold/`. Read the Delta table + history:
```bash
scripts/spark_submit.sh spark/streaming/part5_verify.py --label check --history
```
**Recovery demo (Part 5-F)** – automated: `scripts/recovery_demo.sh` (producer on → run → clean stop → 2 min of production → restart on the same
checkpoint → counts before/after, `offsets/` listing, `kafka-get-offsets`, `kafka-consumer-groups.sh --describe`).
Important: Spark stores offsets in its **checkpoint** and does **not** commit them to Kafka, so `--describe` on a Spark-only group shows
nothing useful. `scripts/mirror_offsets.py` copies the checkpoint offsets into a mirror group so you can place both views side by side.

Design notes you should be able to defend orally:
* The assignment's `dropDuplicates(["tx_id","status"])` is implemented as-is (`DEDUP_MODE=literal`). Because `event_time` is not in the key, **Spark cannot expire that state with the watermark**; `--dedup within_watermark` (`dropDuplicatesWithinWatermark`, Spark ≥ 3.5) bounds the state.
* Silver/Gold are built **after** the watermark: events later than 10 minutes are dropped there (tested). Bronze keeps everything.
* Dedup → window aggregation chains two stateful operators, supported only in **append** mode, so a window is emitted once, ~10 min after it closes (event time). Gold writes are an idempotent `MERGE`.
* Exactly-once holds for *Kafka source (replayable offsets) + checkpoint + idempotent sink* (file sink commit log for Parquet, `MERGE` for Delta). The console sink is neither idempotent nor transactional, so replayed batches print twice: **no** exactly-once claim for it. Kafka itself is at-least-once from the producer here (duplicates are injected on purpose and removed by the dedup).

## Part 6 – graphs
```bash
# 1. graph tables from Silver (vertices id,type; edges src,dst,relationship,transaction_count,total_amount); orphans excluded & counted
scripts/spark_submit.sh graphframes/graph_builder.py                         # -> lake/gold/graph/{vertices,edges}
# 2. GraphFrames: counts, orphan check, find() motifs (shared device, 3-cycle, account->account->merchant), degrees, CC, PageRank
scripts/spark_submit.sh graphframes/graph_analysis.py
# 3. GraphX (Scala) – compile once, then submit
cd graphx && sbt package && cd ..                                            # needs sbt + JDK on the host (or: docker run -v $PWD/graphx:/w -w /w sbtscala/scala-sbt:eclipse-temurin-17.0.8_7_1.9.9_2.12.18 sbt package)
cp graphx/target/scala-2.12/sahlpay-graphx_2.12-1.0.0.jar results/
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
   --class SahlPayGraphX /opt/sahlpay/results/sahlpay-graphx_2.12-1.0.0.jar s3a://lake
# 4. comparison + anomaly detection + figure
scripts/spark_submit.sh graphframes/compare_graphx_graphframes.py
docker compose cp data/ground_truth.json spark-master:/opt/sahlpay/data/ground_truth.json
GROUND_TRUTH=/opt/sahlpay/data/ground_truth.json scripts/spark_submit.sh graphframes/anomaly_detection.py --truth /opt/sahlpay/data/ground_truth.json
```
Outputs: `lake/gold/graph_analysis/anomaly_type=…/` (detections with reason), `lake/gold/graph_analysis_metrics/` (dashboard KPIs),
`lake/gold/graph_metrics/` (degrees/components/PageRank/timings of both libraries), `results/suspicious_subgraph.png`, `results/part6_anomalies.json`
(thresholds, per-scenario recall/precision/FP, threshold sensitivity table). Thresholds: `graphframes/thresholds.json` or `--set key=value`.

Graph model – vertices `(id, type)` wallet|device|merchant; ids are the business ids (`W-…`, `D-…`, `M-…`), asserted globally unique across types.
Edges `USES_DEVICE` (wallet→device), `PAYS` (wallet→merchant, P2M), `TRANSFERS_TO` (wallet→wallet, P2P), aggregated over **COMPLETED** events;
self-transfers are excluded; an edge whose end-point is not a vertex (e.g. unknown merchant) is an orphan and is dropped and counted.
GraphX assigns `VertexId` (Long) = rank of the sorted string id (deterministic).

**Every flagged structure is an indicator that needs investigation, not proof of fraud** (a family sharing a phone, a shop collecting small
payments, a savings circle). The `large_component` rule deliberately ignores the giant organic component.
`networkx/matplotlib` are used **only** to draw the small suspicious subgraph on the driver, never for the analysis.

## Tests
```bash
pip install pyspark==3.5.3 pytest pyarrow matplotlib networkx confluent-kafka     # host, Java 11/17/21 needed
python3 -m pytest tests -q            # runs Spark in local mode (LOCAL_MODE=1), LAKE_ROOT=/tmp/sahlpay_test_lake
```
Covers producer schema/rules/seed reproducibility/duplicates/late events/injected scenarios; `amount_band` (python, UDF, native); RDD vs
DataFrame vs SQL vs plain-Python ground truth; validation, dedup, enrichment; the **real Part-5 transformations** on a file-based stream
(dedup, stream-static join, tumbling/sliding/session windows, late-event dropping); graph integrity, orphan exclusion, shared-device,
cycle and collector detection, end-to-end recovery of the injected scenarios. **Not testable without the cluster**: Kafka source, Delta sink,
GraphFrames `find()`, the `s3a://` MinIO paths – use the verification checklist.

## End-to-end verification checklist
- [ ] `docker compose ps` all healthy; Master UI shows **2 ALIVE workers**; MinIO shows bucket `lake`; topic has 3 partitions
- [ ] Part 1: `part1_cluster_check.py` prints version/master/appName/defaultParallelism
- [ ] Part 2: tables, top-5, lineage, UI screenshots of DAG/stages; `results/part2_rdd.json`
- [ ] Part 3: DF == SQL == RDD totals; `explain(True)` saved; Parquet partitions visible in MinIO; UDF vs native timings
- [ ] Part 4: console micro-batches 0,1,2…; Bronze JSON files; `[PROGRESS late_demo]` before/after the late event
- [ ] Part 5: Silver partitions `city/date`; Delta table + `DESCRIBE HISTORY`; before/after restart counts (no loss, no duplicate); offsets files; consumer-group comparison
- [ ] Part 6: vertex/edge counts, orphans = 0, motif output, GraphX output, comparison (0 degree mismatches expected), anomaly list, FP estimate, PNG, Parquet in `graph_analysis/`
- [ ] `mc ls --recursive local/lake/` shows bronze, silver, gold, checkpoints: `docker compose run --rm --entrypoint mc minio-init ls --recursive local/lake/`

## Troubleshooting
| Symptom | Fix |
|---|---|
| `kafka-init` exits non-zero | topic exists with another partition count: `kafka-topics.sh --delete --topic transactions`, rerun `docker compose up kafka-init` |
| Workers not ALIVE | `docker compose logs spark-worker-1`; lower `WORKER_MEMORY`; check `spark-master` is healthy |
| Job hangs "Initial job has not accepted any resources" | `SPARK_CORES_MAX`/`SPARK_EXECUTOR_MEMORY` exceed the worker size |
| Executors cannot connect to driver | driver ports 7078/7079 are fixed; run jobs from `spark-master` (or Jupyter with `DRIVER_HOST=jupyter`) |
| `ClassNotFoundException: S3AFileSystem / kafka / delta` | image build failed to download jars: `scripts/verify_jars.sh`, then `docker compose build --no-cache` |
| `ModuleNotFoundError: utils` in a Python UDF | `PYTHONPATH` must contain `/opt/sahlpay/spark` on workers (set in the image; for local tests `tests/conftest.py` does it) |
| `import graphframes` fails | GraphFrames JAR missing from `/opt/spark/jars` or not on `PYTHONPATH` (see Dockerfile) |
| `Redefining watermark is disallowed` | apply `withWatermark` once; window helpers take an already-watermarked stream |
| Streaming restarts from scratch | you changed `--checkpoint-suffix`; keep it to resume. `rm`-ing the checkpoint prefix resets the pipeline (Silver would be re-appended: also clear it) |
| Jupyter token | disabled on purpose, port bound to 127.0.0.1 only; do not expose it |

## Shutdown & cleanup
```bash
docker compose --profile producer stop producer
docker compose down            # keeps MinIO data (volume minio-data)
docker compose down -v         # also deletes the lake and all checkpoints
```

## Repository layout
`producer/` generator + `merchants.json` · `spark/` (`batch/` parts 1-3, `streaming/` parts 4-5, `utils/`) · `graphframes/` (builder, GraphFrames, anomaly, comparison, thresholds) ·
`graphx/` Scala sbt project · `notebooks/` · `scripts/` init + run helpers · `docker/spark/` image · `tests/` · `reports/` template + evidence list · `docs/` requirement checklist.
