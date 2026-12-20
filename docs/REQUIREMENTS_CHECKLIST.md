# Requirement → implementation → verification (source of truth: Projet_SahlPay.pdf)

Legend – **V** = executed and verified in the development sandbox (Spark 3.5.3 *local mode*, no Docker); **W** = written and syntax/logic-reviewed but
**not executed** here (needs Docker, Maven Central, Kafka, Delta or GraphFrames JARs) → you must run it; **U** = unit-tested.

| # | PDF requirement | Implementation | Verification | Status |
|---|---|---|---|---|
| 1.1 | Docker Compose: Kafka (KRaft), Master + 2 Workers, MinIO, Jupyter | `docker-compose.yml`, `docker/spark/*` | `docker compose ps`; Master UI 2 workers | W |
| 1.2 | Bucket `lake`, topic `transactions` with 3 partitions | `scripts/init_minio.sh`, `scripts/init_kafka.sh` (fails if ≠ 3) | MinIO console; `kafka-topics --describe` | W |
| 1.3 | SparkSession on `spark://spark-master:7077`, print version/master/appName/`defaultParallelism` | `spark/batch/part1_cluster_check.py`, `utils/storage.py` | run script (local mode run: V) | V (local) / W (cluster) |
| 1.4 | Report: Driver, Executors, Cluster Manager, SparkContext, 2 MapReduce limits | `reports/report_template.md` §3 (prompts, no invented content) | writing | W |
| 2.1–2.2 | `textFile`, `json.loads`, filter COMPLETED | `spark/batch/part2_rdd.py` | `tests/test_transformations.py` vs plain-Python truth | V, U |
| 2.3–2.4 | total per city (map+reduceByKey); average with sum+count in one pass (aggregateByKey) | `rdd_total_by_city`, `rdd_avg_by_city` | same tests | V, U |
| 2.5 | top-5 merchants (takeOrdered) | `rdd_top_merchants` | test + run | V, U |
| 2.6 | `toDebugString()`, transformations vs actions | printed + comments in `part2_rdd.py` | run | V |
| 2.7 | DAG screenshot, #stages, shuffle, lineage | stages read from `statusTracker` → `results/part2_rdd.json`; `--hold` keeps UI alive | **screenshots must come from the cluster** | V (stages), W (UI) |
| 3.1 | explicit `StructType`, no inference | `utils/schemas.py`, `read_transactions_json`, `read_merchants` | `test_explicit_schema_used_no_inference` | V, U |
| 3.2 | per-city total with DataFrame then SQL temp view | `part3_dataframe.py`, `total_by_city` | assert DF == SQL == RDD | V, U |
| 3.3 | join P2M ↔ merchants; amount by category & city | `enrich`, `collected_by_category_city` | test sums | V, U |
| 3.4 | `amount_band`: Python UDF + `when/otherwise`, performance comparison | `utils/transformations.py`; benchmark in `part3_dataframe.py` (cached data, 1× and 16×, fresh query per run) | boundary tests; timings in `results/part3_dataframe.json` | V, U |
| 3.5 | Parquet Silver `lake/silver/transactions_history/` partitioned by `city` | `part3_dataframe.py` | files written locally; **check in MinIO** | V (local) / W (MinIO) |
| 3.6 | `explain(True)`, Catalyst plans, Broadcast/SortMerge | printed + saved; both strategies shown (broadcast disabled for SMJ) | run | V |
| 3.7 | RDD vs DataFrame vs Dataset comparison with measured times | measured RDD/DF medians saved; text in report template §5 | writing from YOUR numbers | V (numbers) / W (text) |
| 4.1–4.2 | `readStream.format("kafka")`, `from_json` with explicit schema | `streaming/part4_streaming.py`, `parse_kafka_value` (parse logic tested on file stream) | cluster run | W (Kafka source), U (parsing) |
| 4.3 | console sink append | `q_console` | screenshot | W |
| 4.4 | raw JSON to `lake/bronze/transactions_raw/` with dedicated checkpoint | `q_bronze` (value kept as raw string + Kafka metadata) | `mc ls` | W |
| 4.5 | counts per city×status, console, complete | `q_counts` | screenshot | W |
| 4.6 | watermark 10 min + late event (15 min) from logs | `q_late` + `ProgressLogger` + `scripts/inject_late_event.py`; late-drop semantics verified on file stream | log lines before/after | U (semantics), W (Kafka demo) |
| 4.7 | theory (infinite table, micro-batch vs continuous, output modes) | report template §6 | writing | W |
| 5.A | `dropDuplicates(["tx_id","status"])` + watermark | `utils/transformations.dedup` (`literal` default; `within_watermark` option) | `test_streaming_logic.py` | U |
| 5.B | stream-static join + `amount_band`, P2P/P2M handled | `enrich` (LEFT join, P2M only) | tests | U |
| 5.C | Silver Parquet `lake/silver/transactions_clean/` by city, date | `streaming/part5_pipeline.py` `q_silver` | cluster | W (writer), U (transform) |
| 5.D | tumbling 10 min; sliding 10/5 min rejection rate; session 5 min per device | `tumbling_kpis`, `sliding_rejection`, `device_sessions` | `test_tumbling_and_sliding_and_session` | U |
| 5.E | Gold Delta `kpi_city_10min`, batch read, `DESCRIBE HISTORY` | `upsert_gold` (MERGE), `part5_verify.py --history` | **needs Delta JAR** | W |
| 5.F | stop → 2 min producer → restart; offsets dir; `kafka-consumer-groups.sh --describe` | `scripts/recovery_demo.sh`, `part5_verify.py`, `scripts/mirror_offsets.py` | before/after counts | W |
| 5.G | exactly-once explanation, console caveat | README "Design notes" + report §7 | writing | W |
| 6.1 | vertices wallet/device/merchant; edges USES_DEVICE/PAYS/TRANSFERS_TO aggregated; stable ids; no orphans | `graphframes/graph_builder.py` | `tests/test_graphs.py` (integrity, orphans, self-transfers) | V, U |
| 6.2 | `GraphFrame(vertices, edges)`, counts by type, orphan check | `graphframes/graph_analysis.py` | needs GraphFrames JAR | W |
| 6.3 | `find()` motifs: shared device, 3-cycle, account→account→merchant; in/outDegrees; collectors | `graph_analysis.py` (motifs); join-equivalent in `anomaly_detection.py` (tested) | motifs W; equivalent logic U | W / U |
| 6.4 | GraphX: Parquet export, Long VertexId, `Graph(v, e)`, degrees, connectedComponents, pageRank on the transfer graph | `graphx/` (`build.sbt`, `SahlPayGraphX.scala`) | **compiled with Spark's bundled scalac and run in local mode**; degrees = independent computation (0 mismatches, 1 985 vertices); `sbt package` itself not run | V (code), W (sbt) |
| 6.5 | compare GraphX vs GraphFrames (degrees, time, API) | `graphframes/compare_graphx_graphframes.py` | needs both outputs | W |
| 6.6 | explicit thresholds, motivated list, injected scenarios found, FP estimate | `anomaly_detection.py`, `thresholds.json`, `evaluate`, `sensitivity` | `test_injected_scenarios_detected_end_to_end` + local run | V, U |
| 6.7 | Parquet under `lake/gold/graph_analysis/` by anomaly type; subgraph picture; dashboard metrics | `anomaly_detection.py` (`graph_analysis/`, `graph_analysis_metrics/`, PNG) | local run produced all three | V (local) |
| 6.8 | report: schemas, captures, results, limits, versions, GraphFrames package, GraphX launch | README + report template §8 | writing | W |
| D.1 | Git repo: compose, PySpark 1-5, GraphFrames, GraphX, README with versions | this repository | — | V |
| D.2 | PDF report ≤ 10 pages | `reports/report_template.md` (budgeted per section; convert with pandoc/LaTeX or paste in Word) | page count | W |
| D.3 | mandatory screenshots | `reports/evidence_checklist.md` (19 items) | your runs | W |
| D.4 | 10-minute defence | demo path = README Part 4/5/6 + `recovery_demo.sh` | rehearse | — |

## Producer requirements (assignment §2.1)
`--mode file --n 50000` / `--mode kafka --rate 20` ✔ · fields ✔ · 300 merchants ✔ · ~5 % late ≤ 15 min ✔ · ~2 % identical duplicates ✔ · shared device / rings / collectors ✔ ·
seeded and configurable ✔ — all covered by `tests/test_producer.py` (**V, U**).

## Known limitations / deviations (documented, not hidden)
1. Docker, Kafka, Delta, GraphFrames and `s3a://` paths could not be run in the sandbox (no Docker, no Maven access) → statuses **W** above.
2. GraphFrames artifact `0.8.3-spark3.5-s_2.12` and the other jar URLs were chosen from knowledge, not downloaded here: run `scripts/verify_jars.sh` first.
3. Gold tumbling KPIs are emitted in **append** mode (dedup + window aggregation = chained stateful operators) → a window appears ~10 min after it closes.
4. Rejection rate = REJECTED / (COMPLETED + REJECTED) per window (each transaction ends in exactly one of the two); documented in code.
5. Literal `dropDuplicates(["tx_id","status"])` keeps unbounded state; `within_watermark` mode provided.
6. Silver/Gold drop events > 10 min late (Bronze keeps them) — intended watermark semantics, verified by test.
7. `kafka-consumer-groups.sh` does not see Spark's progress (offsets live in the checkpoint) → `mirror_offsets.py` provided.
8. Detection quality figures come from synthetic, self-injected scenarios; they say nothing about real fraud.
9. Scala assignment accepts PySpark; GraphX is mandatory Scala and is provided; `sbt package` must be run by you (sbt not available in the sandbox).
