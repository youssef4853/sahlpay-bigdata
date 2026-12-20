---
title: "Plateforme Big Data SahlPay.ma : paiements en temps réel et détection de structures inhabituelles"
subtitle: "Écosystème Big Data 2 – 5ème année EMSI – 2026-2027"
author: "<Nom Prénom 1>, <Nom Prénom 2> (binôme)"
---
<!-- CONSIGNES : 10 pages maximum (PDF). Budget indicatif entre crochets. Remplacer chaque ⟦PREUVE⟧ par une valeur/capture
     issue de VOTRE exécution (dossier results/*.json, console, Spark UI). Ne jamais recopier un chiffre non mesuré. -->

# 1. Introduction et objectifs [0,5 p.]
Contexte : SahlPay.ma (fictif), paiements P2M par QR et transferts P2P ; chaîne analytique complémentaire à PostgreSQL (non remplacé).
Objectifs : ⟦à reformuler : indicateurs par ville / catégorie, taux de rejet, fenêtres, reprise après panne, graphes comptes–appareils–bénéficiaires⟧.

# 2. Architecture et environnement technique [1 p.]
Schéma : producer → Kafka (KRaft, 3 partitions) → Spark Structured Streaming → MinIO (Bronze/Silver/Gold) → GraphFrames/GraphX → indicateurs conformité (copier le diagramme Mermaid du README).
Tableau des versions (Spark 3.5.3, Scala 2.12, Java 17, Kafka 3.8.0, hadoop-aws 3.3.4, Delta 3.2.1, GraphFrames 0.8.3-spark3.5-s_2.12) et justification de leur compatibilité.
Ressources allouées : ⟦cœurs / mémoire des Workers, machine hôte⟧.

# 3. Partie 1 – Cluster et positionnement de Spark [1 p. max]
**Rôles dans notre déploiement.** Driver : ⟦processus spark-submit dans le conteneur spark-master, héberge SparkContext, planifie DAG/tâches⟧ ;
Executors : ⟦JVM lancées sur les 2 Workers, exécutent les tâches et stockent les données en cache/shuffle⟧ ;
Cluster Manager : ⟦Master standalone spark://spark-master:7077⟧ ; SparkContext : ⟦point d'entrée, connexion au Master, création des RDD⟧.
**Limites de MapReduce/Hadoop corrigées par Spark (liées au projet)** : (1) écritures disque entre étapes → ⟦ex. enchaînement filter/map/reduceByKey en mémoire (Partie 2)⟧ ;
(2) absence de traitement continu / API interactive → ⟦Structured Streaming Kafka, Parties 4-5⟧.
Preuve : ⟦capture Master UI : 2 Workers ALIVE⟧ ; ⟦capture console MinIO : bucket lake⟧ ; ⟦sortie part1 : version, master, appName, defaultParallelism = …⟧.

# 4. Partie 2 – Traitement batch SparkCore (RDD) [1 p.]
Tableau total / moyen par ville (⟦results/part2_rdd.json⟧), top 5 commerçants, lineage `toDebugString()` (⟦extrait⟧).
Transformations (lazy) : textFile, map, filter, reduceByKey, aggregateByKey ; actions : collect, takeOrdered. ⟦Capture DAG⟧ ; nombre de stages mesuré : ⟦…⟧.
Shuffle de `reduceByKey` : ⟦explication (combiner côté map, redistribution par clé)⟧. Tolérance aux pannes par lineage : ⟦recalcul des seules partitions perdues⟧.

# 5. Partie 3 – Spark SQL et DataFrames [1,25 p.]
Schémas explicites (StructType), DataFrame vs SQL vs RDD (résultats identiques : ⟦oui/non⟧). Jointure merchants, montant par catégorie et ville.
UDF vs `when/otherwise` : temps ⟦UDF …s / natif …s (1× et ×16)⟧ ; explication ⟦sérialisation JVM↔Python, pas d'optimisation Catalyst/codegen⟧.
`explain(True)` : ⟦plan logique / optimisé / physique commentés ; stratégie observée : BroadcastHashJoin ou SortMergeJoin⟧.
Comparaison RDD / DataFrame / Dataset (typage, Catalyst, Tungsten) appuyée sur les temps mesurés ⟦RDD …s vs DataFrame …s⟧ ; préciser que Dataset typé n'existe qu'en Scala/Java.
Parquet partitionné par city : ⟦capture MinIO⟧.

# 6. Partie 4 – Structured Streaming depuis Kafka [1 p.]
Modèle source → transformation → sink (table infinie), micro-batch (`processingTime`) vs continu (`continuous`), modes append / update / complete.
⟦Capture console : plusieurs micro-batches successifs⟧ ; ⟦fichiers JSON Bronze⟧.
Événement en retard de 15 min : ⟦extraits des lignes [PROGRESS late_demo] : watermark avant/après, numRowsDroppedByWatermark, état⟧ → ⟦interprétation⟧.

# 7. Partie 5 – Pipeline de production, exactly-once et tolérance aux pannes [1,5 p.]
Nettoyage + `dropDuplicates(["tx_id","status"])` + watermark 10 min (limite : état non purgé si event_time absent de la clé ; variante `dropDuplicatesWithinWatermark`).
Enrichissement stream-static, `amount_band`, Silver Parquet city/date. Fenêtres tumbling 10 min, sliding 10/5 min (taux de rejet), session 5 min (par device) : ⟦résultats⟧.
Gold Delta : ⟦capture table + DESCRIBE HISTORY⟧. Reprise : ⟦comptages avant arrêt / après redémarrage, contenu de offsets/, comparaison kafka-consumer-groups.sh⟧ → ⟦perte ? doublon ? conclusion⟧.
Exactly-once : source rejouable (offsets Kafka), checkpoint, sink idempotent (commit log Parquet, MERGE Delta) ; pourquoi la console n'offre pas cette garantie ; limites (producteur at-least-once, événements > watermark écartés).

# 8. Partie 6 – GraphFrames, GraphX et détection de structures inhabituelles [2 p.]
Modèle : sommets (id, type), arêtes (src, dst, relationship, transaction_count, total_amount) ; exclusion des arêtes orphelines : ⟦nombre⟧.
GraphFrames : comptes par type ⟦…⟧, motifs `find()` (appareil partagé, cycle A→B→C→A, compte→compte→commerçant), degrés, collecteurs ⟦captures⟧.
GraphX : VertexId Long, degrees, connectedComponents, pageRank ⟦captures⟧. Comparaison : degrés ⟦mismatches = …⟧, composantes, top-k PageRank, temps ⟦GraphFrames … / GraphX …⟧ (JVM chaude ? taille du graphe ?), API RDD/Scala vs DataFrame/PySpark.
Anomalies : seuils (⟦thresholds.json⟧), liste motivée ⟦…⟧, scénarios injectés retrouvés ⟦recall par scénario⟧, faux positifs ⟦nombre + explication⟧, sensibilité aux seuils ⟦tableau⟧.
Visualisation ⟦results/suspicious_subgraph.png⟧ ; métriques tableau de bord ⟦…⟧. Rappel : indicateurs d'investigation, pas preuve de fraude ; centralité ≠ fraude.

# 9. Résultats, limites et conclusion [0,75 p.]
Synthèse des mesures (débit, latence, temps de requête) ⟦uniquement mesurés⟧. Limites : données synthétiques, seuils calibrés sur le générateur, cluster mono-machine, état de dédoublonnage, latence d'émission des fenêtres en append, etc.
Pistes : ⟦ex. `dropDuplicatesWithinWatermark`, Kafka transactionnel, tableau de bord⟧.

# Annexes (hors limite si autorisé, sinon les supprimer)
Commandes de lancement : voir README.
