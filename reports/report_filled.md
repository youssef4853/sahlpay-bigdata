# SahlPay.ma ? Rapport de projet (valeurs mesur?es)
**Projet:** Plateforme Big Data SahlPay.ma (?cosyst?me Big Data 2, EMSI 2026-2027)
**Note:** Ce rapport contient uniquement des valeurs issues d'ex?cutions r?elles enregistr?es dans `results/`. Les preuves manquantes sont signal?es explicitement.

## 1. Introduction et objectifs
SahlPay.ma (fictif) g?re des paiements P2M (QR) et transferts P2P. La cha?ne Big Data est analytique et compl?mentaire ? PostgreSQL (non remplac?). Objectifs: indicateurs par ville/cat?gorie, taux de rejet, fen?tres temporelles, reprise apr?s panne, analyse de graphes comptes-appareils-b?n?ficiaires.

## 2. Architecture et environnement technique
Flux: `producer -> Kafka (KRaft, topic transactions, 3 partitions) -> Spark Structured Streaming -> MinIO (Bronze/Silver/Gold Delta) -> GraphFrames/GraphX -> indicateurs conformit?`.

| Composant | Version / config mesur?e |
|---|---|
| Apache Spark | 3.5.3 (Scala 2.12, Java 17) |
| Master | spark://spark-master:7077 |
| Workers | 2 workers ALIVE, 2 cores total (capture JSON Master UI) |
| defaultParallelism | 2 |
| Kafka | 3.8.0 (KRaft), topic `transactions`, 3 partitions |
| MinIO | bucket `lake` (S3A s3a://lake) |
| Delta Lake | delta-spark 3.2.1 |
| GraphFrames | 0.8.3-spark3.5-s_2.12 |
| GraphX | spark-graphx_2.12 (Spark 3.5.3) |

Ports h?te (remappage Windows): Spark UI 18080, MinIO 19001/19000, Jupyter 18888, Kafka bootstrap 19094.

## 3. Partie 1 ? Cluster et positionnement de Spark
**R?les (d?ploiement r?el):** Driver = processus `spark-submit` (spark-master) h?bergeant SparkContext, planifie DAG/t?ches; Executors = JVM sur les 2 workers, ex?cutent t?ches + cache/shuffle; Cluster Manager = Standalone `spark://spark-master:7077`; SparkContext = point d'entr?e connect? au Master (appName=`SahlPay-Part1-ClusterCheck`).

**Limites MapReduce/Hadoop corrig?es:** (1) ?critures disque entre ?tapes -> Spark encha?ne transformations en m?moire/DAG (Partie 2: filter/map/reduceByKey sans mat?rialisation disque interm?diaire); (2) pas de traitement continu natif/it?ratif interactif -> Structured Streaming Kafka + micro-batch/fen?tres watermark (Parties 4-5) et r?utilisation des DataFrames cach?s.

Preuves: `results/part1_cluster.json`; `reports/screenshots/01_master_ui.json` (2 workers ALIVE); `reports/screenshots/topic_describe.txt` (3 partitions). *Capture PNG UI manquante.*

## 4. Partie 2 ? Spark Core RDD
Source: `s3a://lake/bronze/history/transactions_history.jsonl` (50 000 transactions). Temps mesur?: total par ville 7.113 s (2 stages), avg 0.945 s, top5 0.78 s.

| Ville | Montant total | Nb tx | Moyenne |
|---|---:|---:|---:|
| Agadir | 352125.29 | 1135 | 310.24 |
| Casablanca | 1203677.22 | 4456 | 270.13 |
| Fes | 374063.22 | 1411 | 265.11 |
| Kenitra | 275087.29 | 847 | 324.78 |
| Marrakech | 406648.57 | 1462 | 278.15 |
| Meknes | 256871.85 | 946 | 271.53 |
| Oujda | 211514.51 | 745 | 283.91 |
| Rabat | 554463.51 | 2002 | 276.95 |
| Tanger | 425467.27 | 1615 | 263.45 |
| Tetouan | 198510.65 | 725 | 273.81 |

Top 5 marchands (P2M COMPLETED):
| Merchant | Nb paiements |
|---|---:|
| M-002 | 320 |
| M-007 | 197 |
| M-003 | 180 |
| M-001 | 161 |
| M-029 | 159 |

Transformations (lazy): `textFile`, `map` (parse), `filter` (COMPLETED), `map/reduceByKey`, `aggregateByKey`. Actions: `collect`, `takeOrdered`/`count`. Shuffle: `reduceByKey` combine c?t? map puis shuffle des paires par cl? avant r?duction; observ? via jobs ? 2 stages. Tol?rance pannes: lineage RDD (`toDebugString`) permet de recalculer uniquement les partitions perdues.
*Preuve DAG/stages UI manquante.*

## 5. Partie 3 ? Spark SQL & DataFrames
Lecture JSON avec sch?mas explicites (`StructType`). DataFrame/SQL/RDD coh?rents. Jointure P2M/merchants: montant collect? par cat?gorie et ville (voir `results/part3_dataframe.json`).

UDF `amount_band` vs `when/otherwise` (mesur?):
| Jeu | Lignes | UDF median (s) | Natif median (s) |
|---|---:|---:|---:|
| 1x | 50000 | 0.712 | 0.443 |
| 16x | 800000 | 4.041 | 0.767 |

Natif plus rapide (Catalyst optimise/fusionne, pas de s?rialisation JVM<->Python UDF). `explain(True)` (captur?): plan logique/optimis?/physique montre **BroadcastHashJoin** (merchants broadcast) avec filtres pouss?s; variante sans broadcast => plan physique diff?rent (shuffle join). Parquet Silver: `lake/silver/transactions_history/` partitionn? par `city` (confirm? MinIO).
RDD vs DataFrame vs Dataset: RDD bas niveau sans optimiseur; DataFrame = sch?ma + Catalyst/Tungsten (plus efficace); Dataset = typage Scala/Java (absent PySpark).

## 6. Partie 4 ? Structured Streaming depuis Kafka
Impl?ment? (`spark/streaming/part4_streaming.py`): source Kafka `transactions`, `from_json` sch?ma explicite, console append, Bronze JSON `lake/bronze/transactions_raw/` + checkpoint `checkpoints/part4_bronze`, agr?gation ville/statut (complete), fen?tre watermark 10 min. 
Preuves: Bronze raw + checkpoints pr?sents (`reports/screenshots/11_mc_ls.txt`). 
**Manquant:** capture console multi micro-batches; preuve late-event 15 min (`scripts/inject_late_event.py --bootstrap localhost:19094`) avec `[PROGRESS late_demo]` (watermark/`numRowsDroppedByWatermark`).
Concepts: table infinie; micro-batch (trigger processingTime) vs continuous; modes append/update/complete.

## 7. Partie 5 ? Pipeline production, exactly-once, tol?rance aux pannes
Impl?ment? (`spark/streaming/part5_pipeline.py`): nettoyage/d?doublonnage `dropDuplicates(["tx_id","status"])` + watermark 10 min, enrichissement stream-static merchants + `amount_band`, Silver Parquet `lake/silver/transactions_clean/` partitionn? city/date, fen?tres tumbling 10 min, sliding 10/5 min (taux rejet), session 5 min par device; Gold Delta `lake/gold/kpi_city_10min/`.
Preuves (`results/part5_verify_check.json`): Silver 22972 lignes (22972 distinctes), Gold windows=40 (initiated=7791, completed=7030, rejected=705), dernier offset `s3a://lake/checkpoints/part5_silver_v1/offsets/9`. `DESCRIBE HISTORY` captur? (`reports/screenshots/12_delta_history.txt`).
**Manquant (critique):** preuve stop/2 min/restart avec comptages avant/apr?s, `offsets/` et `kafka-consumer-groups.sh --describe` (`scripts/recovery_demo.sh`, bootstrap `localhost:19094`).
Exactly-once: source rejouable (offsets Kafka) + checkpoint (?tat+offsets) + sink idempotent/transactionnel (Parquet commit log, Delta log/MERGE). Console non exactly-once. Limites: producteur at-least-once, ?v?nements > watermark ?cart?s, ?tat d?dup born?.

## 8. Partie 6 ? GraphFrames, GraphX et d?tection d'anomalies
**Mod?le:** sommets (id,type)=wallet/device/merchant; ar?tes (src,dst,relationship,transaction_count,total_amount)=USES_DEVICE,PAYS,TRANSFERS_TO; IDs stables; ar?tes orphelines exclues.

Construction (`results/part6_graph_build.json`): wallet=2147, device=2098, merchant=300; USES_DEVICE=2144, PAYS=8631, TRANSFERS_TO=4018; orphan_edges_excluded=0.

**GraphFrames:** motifs `find()` (appareils partag?s, cycles A->B->C->A, cha?ne compte->compte->marchand), degr?s, connectedComponents/PageRank. *Ex?cution relanc?e; confirmation des sorties components/pagerank/timings en cours (Docker instable).*

**GraphX (Scala)** (`results/graphx_run.log`, jar `graphx/target/scala-2.12/sahlpay-graphx_2.12-1.0.0.jar`):
wallet vertices mapped to Long ids: 2147
GraphX graph: 2147 vertices, 4018 edges
timings (s): degrees=1.074 connectedComponents=2.973 pageRank=12.564
Top 10 PageRank: W-11825 (15.031), W-10137 (14.399), W-10235 (13.371), W-11934 (11.947), W-10179 (11.623), W-11802 (11.411), W-11838 (10.889), W-10237 (10.886), W-11930 (10.417), W-10152 (10.319)
Largest connected components (transfer graph): 1865, 39, 38, 34, 3
PageRank = indicateur structurel, pas une preuve de fraude.

**Anomalies** (`results/part6_anomalies.json`, seuils `graphframes/thresholds.json`): 
- shared_device: injected=3, detected=3, TP=3, FP=0, recall=1.0, precision=1.0
- collector: injected=3, detected=3, TP=3, FP=0, recall=1.0, precision=1.0
- circular_transfer: injected=3, detected=3, TP=3, FP=0, recall=1.0, precision=1.0
- large_component: injected=3, detected=3, TP=3, FP=0, recall=1.0, precision=1.0

Seuils: {"shared_device_min_accounts": 4, "collector_min_senders": 20, "collector_max_avg_amount": 100.0, "component_min_size": 20, "component_max_size": 500, "cycle_min_edge_tx": 2}. Tailles composantes (top): [{'entity_id': 'W-10000', 'metric_value': 1865}, {'entity_id': 'W-20082', 'metric_value': 39}, {'entity_id': 'W-20036', 'metric_value': 38}, {'entity_id': 'W-20128', 'metric_value': 34}, {'entity_id': 'W-20030', 'metric_value': 3}].
Visualisation: `results/suspicious_subgraph.png`. Exports graph_analysis pr?sents (MinIO). 
**Comparaison GraphX vs GraphFrames:** `graphframes/compare_graphx_graphframes.py` pr?t; *? ex?cuter une fois graphframes_components/pagerank r?g?n?r?s* (m?me sous-graphe, degr?s mismatch=0 attendu, composantes, top-k PageRank, temps).

## 9. R?sultats, limites, conclusion
Mesures r?elles: cluster 2 workers/2 cores; batch 50k tx; Part 5 v?rifi?e (22972 silver distinct, 40 fen?tres gold). Limites: donn?es synth?tiques, seuils calibr?s sur g?n?rateur, cluster mono-machine, instabilit? Docker Desktop Windows (pipe 500/chemins), certaines preuves live (recovery/late-event/compare GraphFrames complet) ? recapturer. Pistes: `dropDuplicatesWithinWatermark`, producteur idempotent, dashboard conformit?.

## Annexes (preuves)
- `results/part1_cluster.json`, `results/part2_rdd.json`, `results/part3_dataframe.json`
- `results/part5_verify_check.json`, `reports/screenshots/12_delta_history.txt`
- `results/part6_graph_build.json`, `results/part6_anomalies.json`, `results/graphx_run.log`, `results/suspicious_subgraph.png`
- `reports/screenshots/01_master_ui.json`, `11_mc_ls.txt`, `06_explain.txt`
