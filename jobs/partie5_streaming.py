"""Partie 5 — Structured Streaming depuis Kafka.

Requêtes lancées en parallèle sur le même flux Kafka :

1. ``console_brut``      : flux parsé affiché en console (outputMode append) ;
2. ``bronze_orders_raw`` : flux brut JSON écrit dans lake/bronze/orders_raw/ (checkpoint dédié) ;
3. ``compte_ville_statut``: nombre de commandes par ville et statut (outputMode complete) ;
4. ``watermark_5min``    : comptage par fenêtres de 5 min avec watermark de 10 min sur event_time
                           (outputMode update). Le journal affiche le watermark courant et le
                           nombre de lignes rejetées car trop en retard.

Lancement (le producteur doit tourner : docker compose run --rm producer --mode kafka --rate 20) :

    docker compose exec jupyter bash /home/jovyan/jobs/submit.sh \
        /home/jovyan/jobs/partie5_streaming.py --duration 300
"""

import argparse
import time

from pyspark.sql import functions as F

from common import BRONZE_ORDERS_RAW, CHECKPOINTS, build_spark, parse_orders, read_kafka


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=300, help="Durée d'exécution en secondes.")
    parser.add_argument("--trigger", default="15 seconds", help="Intervalle des micro-batches.")
    parser.add_argument("--starting-offsets", default="latest")
    args = parser.parse_args()

    spark = build_spark("fastfood-partie5-streaming")
    print(f"Spark {spark.version} | master {spark.sparkContext.master}", flush=True)

    # 1) Source : topic Kafka "orders"
    raw = read_kafka(spark, args.starting_offsets)
    # 2) value -> colonnes typées avec from_json et le schéma de la Partie 3
    orders = parse_orders(raw)

    # 3) Sink console, mode append : chaque micro-batch affiche les nouvelles lignes
    console_brut = (
        orders.select("order_id", "city", "status", "amount_mad", "courier_id", "event_time",
                      "kafka_partition", "kafka_offset")
        .writeStream.queryName("console_brut")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 8)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 4) Sink fichier Bronze : le JSON brut tel que lu dans Kafka, avec ses métadonnées
    bronze = (
        raw.select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            "topic", "partition", "offset", "timestamp",
        )
        .writeStream.queryName("bronze_orders_raw")
        .format("json")
        .outputMode("append")
        .option("path", BRONZE_ORDERS_RAW)
        .option("checkpointLocation", f"{CHECKPOINTS}/partie5_bronze_orders_raw")
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 5) Agrégation : commandes par ville et par statut, mode complete (table entière à chaque batch)
    compte = (
        orders.groupBy("city", "status").count()
        .orderBy("city", "status")
        .writeStream.queryName("compte_ville_statut")
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .option("numRows", 50)
        .trigger(processingTime=args.trigger)
        .start()
    )

    # 6) Watermark de 10 minutes sur event_time
    fenetres = (
        orders.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "city")
        .count()
        .select(
            F.col("window.start").alias("debut"),
            F.col("window.end").alias("fin"),
            "city", "count",
        )
        .writeStream.queryName("watermark_5min")
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", 30)
        .trigger(processingTime=args.trigger)
        .start()
    )

    started = time.time()
    last_batch = -1
    try:
        while time.time() - started < args.duration:
            time.sleep(5)
            progress = fenetres.lastProgress
            if not progress or progress["batchId"] == last_batch:
                continue
            last_batch = progress["batchId"]
            event_time = progress.get("eventTime", {})
            dropped = sum(op.get("numRowsDroppedByWatermark", 0) for op in progress.get("stateOperators", []))
            print(
                f"[WATERMARK] batch={progress['batchId']} lignes={progress['numInputRows']} "
                f"max_event_time={event_time.get('max')} watermark={event_time.get('watermark')} "
                f"rejetees_car_trop_en_retard={dropped}",
                flush=True,
            )
            bronze_progress = bronze.lastProgress
            if bronze_progress:
                print(
                    f"[BRONZE] batch={bronze_progress['batchId']} lignes_ecrites={bronze_progress['numInputRows']}",
                    flush=True,
                )
    finally:
        for query in (console_brut, bronze, compte, fenetres):
            query.stop()
        print("Requêtes arrêtées.", flush=True)
        spark.stop()


if __name__ == "__main__":
    main()
