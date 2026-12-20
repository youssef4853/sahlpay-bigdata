# Preuves obligatoires à capturer lors de VOS exécutions (aucune n'est pré-remplie)

| # | Preuve exigée par le sujet | Comment l'obtenir | Fichier de sortie conseillé (`reports/screenshots/`) |
|---|---|---|---|
| 1 | Spark Master UI avec **2 Workers actifs** | http://localhost:8080 | 01_master_ui.png |
| 2 | Console MinIO : bucket `lake` | http://localhost:9001 | 02_minio_lake.png |
| 3 | SparkSession : version, master, appName, defaultParallelism | `part1_cluster_check.py` | 03_part1_console.png |
| 4 | DAG + stages Spark UI (Partie 2) | `part2_rdd.py <path> --hold 180`, http://localhost:4040 | 04_dag_part2.png, 04_stages_part2.png |
| 5 | DAG + stages Spark UI (Partie 3) | idem `part3_dataframe.py` | 05_dag_part3.png |
| 6 | `explain(True)` de la jointure | sortie console / `results/part3_dataframe.json` | 06_explain.txt |
| 7 | Parquet Silver history partitionné par city | console MinIO | 07_silver_history.png |
| 8 | Sink console, **plusieurs micro-batches** | `part4_streaming.py` | 08_console_batches.png |
| 9 | Fichiers JSON Bronze | `mc ls --recursive local/lake/bronze/transactions_raw/` | 09_bronze.png |
| 10 | Log `[PROGRESS late_demo]` avant/après l'événement en retard | `inject_late_event.py` | 10_late_event.txt |
| 11 | `mc ls --recursive local/lake/` (bronze, silver, gold) | `docker compose run --rm --entrypoint mc minio-init ls --recursive local/lake/` | 11_mc_ls.txt |
| 12 | `DESCRIBE HISTORY` sur la table Delta Gold | `part5_verify.py --history` | 12_delta_history.txt |
| 13 | Comptages avant/après redémarrage + `offsets/` | `recovery_demo.sh` | 13_recovery.txt |
| 14 | `kafka-consumer-groups.sh --describe` | `recovery_demo.sh` + `mirror_offsets.py` | 14_consumer_groups.txt |
| 15 | Modèle du graphe (schéma sommets/arêtes) | dessiner / `graph_builder.py` stats | 15_graph_model.png |
| 16 | Motif GraphFrames (appareil partagé ou cycle) | `graph_analysis.py` | 16_motif.png |
| 17 | Résultat d'un algorithme GraphX | `SahlPayGraphX` (spark-submit) | 17_graphx.png |
| 18 | Liste des cas suspects + comparaison des degrés + exports Parquet | `anomaly_detection.py`, `compare_graphx_graphframes.py`, MinIO `gold/graph_analysis/` | 18_*.png |
| 19 | Visualisation d'un sous-graphe suspect | `results/suspicious_subgraph.png` | 19_subgraph.png |
