"""Partie 6 — Vérifications en batch.

1. Relit la table Delta Gold et affiche DESCRIBE HISTORY.
2. Lit les derniers fichiers checkpoints/.../offsets de la requête Silver.
3. Compare avec les offsets de fin du topic Kafka.
4. Contrôle Silver : aucun doublon (order_id, status), et chaque événement Kafka absent
   de Silver est expliqué par le watermark (arrivé avec plus de ~10 min de retard).

    docker compose exec jupyter bash /home/jovyan/jobs/submit.sh /home/jovyan/jobs/partie6_verification.py
"""

import json

from pyspark.sql import functions as F

from common import (
    CHECKPOINTS,
    GOLD_KPI_CITY_10MIN,
    KAFKA_BOOTSTRAP,
    SILVER_ORDERS_CLEAN,
    TOPIC,
    ORDER_SCHEMA,
    build_spark,
)


def title(text: str) -> None:
    print(f"\n{'=' * 8} {text} {'=' * 8}", flush=True)


def checkpoint_offsets(spark, query_dir: str):
    """Retourne [(batch_id, {partition: offset})] lus dans checkpoints/<query>/offsets."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(f"{CHECKPOINTS}/{query_dir}/offsets")
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        return []
    entries = []
    for status in fs.listStatus(path):
        name = status.getPath().getName()
        if not name.isdigit():
            continue
        stream = fs.open(status.getPath())
        reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream))
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(line)
            line = reader.readLine()
        reader.close()
        offsets = json.loads(lines[-1])[TOPIC]
        entries.append((int(name), {int(p): int(o) for p, o in offsets.items()}))
    return sorted(entries)


def checkpoint_offsets_commits(spark, query_dir: str):
    """Liste les batches validés (fichiers checkpoints/<query>/commits/N)."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(f"{CHECKPOINTS}/{query_dir}/commits")
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        return []
    return [(int(s.getPath().getName()), None) for s in fs.listStatus(path) if s.getPath().getName().isdigit()]


def main() -> None:
    spark = build_spark("fastfood-partie6-verification")

    title("Gold : lake/gold/kpi_city_10min (relu en batch)")
    gold = spark.read.format("delta").load(GOLD_KPI_CITY_10MIN)
    gold.orderBy(F.desc("window_start"), "city").show(24, truncate=False)
    print(f"Fenêtres Gold : {gold.count()}")

    title("DESCRIBE HISTORY")
    spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI_CITY_10MIN}`").select(
        "version", "timestamp", "operation", "operationMetrics"
    ).show(15, truncate=110)

    title("Checkpoint Silver : derniers fichiers offsets")
    entries = checkpoint_offsets(spark, "silver_orders_clean")
    for batch_id, offsets in entries[-6:]:
        print(f"offsets/{batch_id} -> {offsets} (total {sum(offsets.values())})")
    if not entries:
        print("Aucun checkpoint : lancer partie6_pipeline.py d'abord.")
        spark.stop()
        return
    # Un fichier offsets/N est écrit avant le batch N, commits/N après : on garde le dernier batch validé.
    committed_ids = {batch_id for batch_id, _ in checkpoint_offsets_commits(spark, "silver_orders_clean")}
    validated = [entry for entry in entries if entry[0] in committed_ids] or entries
    last_batch, committed = validated[-1]
    print(f"Dernier batch validé (commits/{last_batch}) : {committed}")

    title("Kafka : offsets de fin du topic")
    kafka_all = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    end_offsets = {
        row["partition"]: row["end"]
        for row in kafka_all.groupBy("partition").agg((F.max("offset") + 1).alias("end")).collect()
    }
    print(f"Fin du topic : {dict(sorted(end_offsets.items()))} (total {sum(end_offsets.values())})")
    lag = {p: end_offsets.get(p, 0) - committed.get(p, 0) for p in sorted(end_offsets)}
    print(f"Retard de lecture du pipeline (fin du topic - checkpoint) : {lag}")

    title("Silver : contrôle sans perte ni doublon")
    silver = spark.read.parquet(SILVER_ORDERS_CLEAN)
    silver_rows = silver.count()
    silver_keys = silver.select("order_id", "status").distinct().count()
    doublons = silver_rows - silver_keys
    print(f"Lignes Silver : {silver_rows} | couples (order_id, status) distincts : {silver_keys} | doublons : {doublons}")

    # Événements Kafka déjà couverts par le checkpoint, dédoublonnés.
    ending = json.dumps({TOPIC: {str(p): o for p, o in committed.items()}})
    consumed = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", ending)
        .load()
        .select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"), F.col("timestamp"))
        .select("o.order_id", "o.status", F.to_timestamp("o.event_time").alias("event_time"), "timestamp")
    )
    kafka_messages = consumed.count()
    first_arrivals = consumed.groupBy("order_id", "status").agg(
        F.min("event_time").alias("event_time"), F.min("timestamp").alias("arrivee_kafka")
    )
    kafka_keys = first_arrivals.count()
    print(f"Messages Kafka lus par le pipeline : {kafka_messages} | couples distincts : {kafka_keys} "
          f"| doublons supprimés : {kafka_messages - kafka_keys}")

    missing = first_arrivals.join(silver.select("order_id", "status").distinct(), ["order_id", "status"], "left_anti")
    missing = missing.withColumn(
        "retard_min", F.round((F.unix_timestamp("arrivee_kafka") - F.unix_timestamp("event_time")) / 60, 1)
    )
    nb_missing = missing.count()
    print(f"Événements absents de Silver : {nb_missing}")
    if nb_missing:
        missing.agg(
            F.min("retard_min").alias("retard_min_minimum"),
            F.round(F.avg("retard_min"), 1).alias("retard_min_moyen"),
            F.max("retard_min").alias("retard_min_maximum"),
        ).show()
        missing.orderBy("retard_min").show(5, truncate=False)
    non_expliques = missing.filter(F.col("retard_min") < 5).count()
    print(f"Absents arrivés avec moins de 5 min de retard (perte non expliquée) : {non_expliques}")
    verdict = "OK" if doublons == 0 and non_expliques == 0 else "À VÉRIFIER"
    print(f"\nVerdict exactly-once Silver : {verdict}")
    spark.stop()


if __name__ == "__main__":
    main()
