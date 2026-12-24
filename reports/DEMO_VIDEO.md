# Démonstration vidéo réelle — SahlPay.ma

Fichier : `reports/demo_sahlpay_video.mp4` (1920×1080, H.264, 5 i/s, ~1 min 59 s, ~7,5 Mo).
Chronologie exacte des scènes : `reports/demo_timeline.json`.

## Comment cette vidéo a été faite

Il s'agit d'un **enregistrement réel de l'écran** (capture de bureau via `PIL.ImageGrab`, encodage `ffmpeg`/libx264) pendant que le stack Docker tournait : le navigateur Microsoft Edge a été piloté sur les vraies interfaces (Spark Master UI, Spark Jobs UI, Console MinIO, fichiers JSON/TXT/PDF/PNG du dépôt) et de vrais terminaux PowerShell exécutaient `docker compose`, `spark-submit` et `mc ls`. **Aucune image ni aucune donnée n'a été inventée** : les temps affichés lors de l'exécution en direct sont ceux de cette exécution, et les résultats persistés sont ceux des fichiers `results/*.json` du dépôt.

## Sommaire (chapitres)

| Temps | Démonstration |
|---|---|
| 00:00 | Titre : SahlPay.ma, BENAMAR Youssef & HABET Soukaina |
| 00:06 | `docker compose ps` : 5 conteneurs actifs |
| 00:13 | Spark Master UI (`:18080`) : Spark 3.5.3, 2 Workers ALIVE, 2 cœurs |
| 00:22 | Console MinIO (`:19001`) : bucket `lake`, puis dossier `gold` |
| 00:32 | `spark-submit part2_rdd.py` en direct (batch RDD, 50 000 transactions) |
| 00:41 | Spark Jobs UI (`:4040`) : 4 jobs réussis de l'application |
| 00:47 | DAG du job 0 : transformations et 2 stages (shuffle `reduceByKey`) |
| 00:54 | Stages Spark UI |
| 00:59 | Kafka : `kafka-topics.sh --describe --topic transactions` (3 partitions) et état du groupe miroir (`LAG=0`) |
| 01:08 | Fichiers JSON Bronze écrits par le sink Structured Streaming (`mc ls`) |
| 01:14 | Exports Parquet Gold (`graph_metrics`) |
| 01:20 | `results/part2_rdd.json` (résultats mesurés : Casablanca 4 456 tx / 1 203 677,22 MAD) |
| 01:25 | `results/part6_comparison.json` (0 écart degrés, 169/169 composantes, 20/20 top-k PageRank) |
| 01:29 | Delta Lake `DESCRIBE HISTORY` (v0 WRITE, v1/v2 MERGE) |
| 01:34 | Preuve de reprise après 2 min d'arrêt (`13_recovery.txt`) |
| 01:38 | Rapport final PDF (8 pages, 6 captures réelles) |
| 01:46 | Sous-graphe suspect détecté (`fig_suspicious_subgraph.png`) |
| 01:52 | Conclusion et emplacements des preuves |
