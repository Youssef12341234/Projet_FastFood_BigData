"""Partie 6 — Pipeline de production Spark-Kafka.

Flux : Kafka (orders) -> parsing -> watermark 10 min -> dédoublonnage (order_id, status)
-> jointure stream-static avec les restaurants -> distance_band, puis :

* ``silver_orders_clean`` : Parquet dans lake/silver/orders_clean/, partitionné par city et date ;
* ``gold_kpi_city_10min`` : fenêtre tumbling de 10 min par ville (commandes et CA), écrite en
  Delta Lake dans lake/gold/kpi_city_10min/ par un MERGE idempotent (foreachBatch) ;
* ``sliding_annulation``  : fenêtre glissante de 10 min toutes les 5 min, taux d'annulation ;
* ``session_livreurs``    : fenêtre de session (inactivité de 5 min) par courier_id.

Chaque requête a son propre checkpoint dans lake/checkpoints/ : à l'arrêt puis au
redémarrage, la lecture reprend aux offsets enregistrés.

    docker compose exec jupyter bash /home/jovyan/jobs/submit.sh \
        /home/jovyan/jobs/partie6_pipeline.py --duration 600
"""

import argparse
import json
import time

from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast
from pyspark.sql.streaming import StreamingQueryListener

from common import (
    BRONZE_RESTAURANTS,
    CHECKPOINTS,
    GOLD_KPI_CITY_10MIN,
    KAFKA_BOOTSTRAP,
    RESTAURANT_SCHEMA,
    SILVER_ORDERS_CLEAN,
    TOPIC,
    build_spark,
    distance_band,
    parse_orders,
    read_kafka,
)

GOLD_DDL = f"""
CREATE TABLE IF NOT EXISTS delta.`{GOLD_KPI_CITY_10MIN}` (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    city STRING,
    nb_commandes BIGINT,
    nb_livrees BIGINT,
    nb_annulees BIGINT,
    nb_evenements BIGINT,
    ca_livre_mad DOUBLE,
    maj_batch_id BIGINT,
    maj_le TIMESTAMP
) USING DELTA
"""


def clean_stream(spark, starting_offsets, group_id=None):
    """Source Kafka nettoyée : watermark + dédoublonnage (order_id, status)."""
    orders = parse_orders(read_kafka(spark, starting_offsets, group_id))
    return (
        orders.filter(F.col("order_id").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", "10 minutes")
        # Version Spark 3.5 de dropDuplicates(["order_id", "status"]) combiné au watermark :
        # le doublon est supprimé tant qu'il arrive moins de 10 min après l'original,
        # et l'état est purgé derrière le watermark (sinon il grossirait sans fin).
        .dropDuplicatesWithinWatermark(["order_id", "status"])
    )


def upsert_gold(batch_df, batch_id):
    """Sink transactionnel et idempotent : rejouer un batch réécrit les mêmes valeurs."""
    if batch_df.isEmpty():
        return
    session = batch_df.sparkSession
    (
        batch_df.withColumn("maj_batch_id", F.lit(batch_id).cast("bigint"))
        .withColumn("maj_le", F.current_timestamp())
        .createOrReplaceTempView("kpi_updates")
    )
    session.sql(f"""
        MERGE INTO delta.`{GOLD_KPI_CITY_10MIN}` AS t
        USING kpi_updates AS s
        ON t.city = s.city AND t.window_start = s.window_start
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


class KafkaGroupReporter:
    """Recopie la progression de la requête Silver dans un consumer group Kafka.

    Structured Streaming ne commite pas ses offsets dans Kafka : la reprise repose
    uniquement sur le checkpoint. Cette recopie (après chaque batch validé) sert
    au suivi avec kafka-consumer-groups.sh --describe, jamais à la reprise.
    """

    def __init__(self, spark, group_id: str):
        jvm = spark.sparkContext._jvm
        self.jvm = jvm
        props = jvm.java.util.Properties()
        props.put("bootstrap.servers", KAFKA_BOOTSTRAP)
        props.put("group.id", group_id)
        props.put("enable.auto.commit", "false")
        deserializer = "org.apache.kafka.common.serialization.ByteArrayDeserializer"
        props.put("key.deserializer", deserializer)
        props.put("value.deserializer", deserializer)
        self.consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer(props)

    def commit(self, end_offsets: dict) -> None:
        offsets = self.jvm.java.util.HashMap()
        for partition, offset in end_offsets.get(TOPIC, {}).items():
            offsets.put(
                self.jvm.org.apache.kafka.common.TopicPartition(TOPIC, int(partition)),
                self.jvm.org.apache.kafka.clients.consumer.OffsetAndMetadata(
                    self.jvm.java.lang.Long.parseLong(str(offset))
                ),
            )
        self.consumer.commitSync(offsets)

    def close(self) -> None:
        self.consumer.close()


class ProgressLogger(StreamingQueryListener):
    def __init__(self, reporter: KafkaGroupReporter):
        self.reporter = reporter

    def onQueryStarted(self, event):
        print(f"[START] {event.name} id={event.id} run={event.runId}", flush=True)

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        source = progress["sources"][0] if progress.get("sources") else {}
        start, end = source.get("startOffset"), source.get("endOffset")
        start = json.loads(start) if isinstance(start, str) else start
        end = json.loads(end) if isinstance(end, str) else end
        dropped = sum(op.get("numRowsDroppedByWatermark", 0) for op in progress.get("stateOperators", []))
        print(
            f"[PROGRESS] {progress['name']} batch={progress['batchId']} lignes={progress['numInputRows']} "
            f"watermark={progress.get('eventTime', {}).get('watermark')} rejetees_retard={dropped} "
            f"start={json.dumps(start)} end={json.dumps(end)}",
            flush=True,
        )
        if progress["name"] == "silver_orders_clean" and end:
            self.reporter.commit(end)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[STOP] id={event.id} exception={event.exception}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=600)
    parser.add_argument("--trigger", default="30 seconds")
    parser.add_argument("--starting-offsets", default="earliest",
                        help="Utilisé seulement au premier démarrage ; ensuite le checkpoint fait foi.")
    args = parser.parse_args()

    spark = build_spark("fastfood-partie6-pipeline")
    print(f"Spark {spark.version} | master {spark.sparkContext.master}", flush=True)

    restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(BRONZE_RESTAURANTS).cache()
    print(f"Référentiel restaurants : {restaurants.count()} lignes", flush=True)
    spark.sql(GOLD_DDL)

    # Journal de chaque micro-batch (listener : aucun batch n'est manqué, y compris
    # le premier après un redémarrage) + recopie des offsets Silver dans Kafka.
    reporter = KafkaGroupReporter(spark, "fastfood-partie6-silver")
    spark.streams.addListener(ProgressLogger(reporter))

    def enriched(group_id=None):
        # Jointure stream-static : le petit référentiel est diffusé à chaque executor.
        return (
            clean_stream(spark, args.starting_offsets, group_id)
            .join(broadcast(restaurants), "restaurant_id", "left")
            .withColumn("distance_band", distance_band())
            .withColumn("date", F.to_date("event_time"))
        )

    # --- Sink Silver : Parquet partitionné par city et date ------------------------------
    silver = (
        enriched()
        .writeStream.queryName("silver_orders_clean")
        .format("parquet")
        .outputMode("append")
        .partitionBy("city", "date")
        .option("path", SILVER_ORDERS_CLEAN)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_orders_clean")
        .trigger(processingTime=args.trigger)
        .start()
    )

    # --- Fenêtre tumbling 10 min -> Gold Delta ------------------------------------------
    tumbling = (
        enriched()
        .groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(
            F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_commandes"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("nb_livrees"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_annulees"),
            F.count("*").alias("nb_evenements"),
            F.round(
                F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0.0)), 2
            ).alias("ca_livre_mad"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city", "nb_commandes", "nb_livrees", "nb_annulees", "nb_evenements", "ca_livre_mad",
        )
    )
    gold = (
        tumbling.writeStream.queryName("gold_kpi_city_10min")
        .outputMode("update")
        .foreachBatch(upsert_gold)
        .option("checkpointLocation", f"{CHECKPOINTS}/gold_kpi_city_10min")
        .trigger(processingTime=args.trigger)
        .start()
    )

    # --- Fenêtre glissante 10 min / 5 min : taux d'annulation ---------------------------
    sliding = (
        enriched()
        .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
        .agg(
            F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("creees"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("annulees"),
        )
        .select(
            F.col("window.start").alias("debut"),
            F.col("window.end").alias("fin"),
            "city", "creees", "annulees",
            F.round(F.col("annulees") / F.greatest(F.col("creees"), F.lit(1)) * 100, 1).alias("taux_annulation_pct"),
        )
        .writeStream.queryName("sliding_annulation")
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", 40)
        .option("checkpointLocation", f"{CHECKPOINTS}/sliding_annulation")
        .trigger(processingTime=args.trigger)
        .start()
    )

    # --- Fenêtre de session par livreur (5 min d'inactivité) ----------------------------
    sessions = (
        enriched()
        .groupBy(F.session_window("event_time", "5 minutes"), "courier_id", "city")
        .agg(
            F.count("*").alias("nb_evenements"),
            F.min("event_time").alias("premier_evenement"),
            F.max("event_time").alias("dernier_evenement"),
        )
        .select(
            "courier_id", "city",
            F.col("session_window.start").alias("session_debut"),
            F.col("session_window.end").alias("session_fin"),
            F.round(
                (F.unix_timestamp("session_window.end") - F.unix_timestamp("session_window.start")) / 60, 1
            ).alias("duree_session_min"),
            F.round(
                (F.unix_timestamp("dernier_evenement") - F.unix_timestamp("premier_evenement")) / 60, 1
            ).alias("duree_active_min"),
            "nb_evenements",
        )
        .writeStream.queryName("session_livreurs")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 40)
        .option("checkpointLocation", f"{CHECKPOINTS}/session_livreurs_v2")
        .trigger(processingTime=args.trigger)
        .start()
    )

    queries = [silver, gold, sliding, sessions]
    started = time.time()
    try:
        while time.time() - started < args.duration:
            time.sleep(5)
            for query in queries:
                exc = query.exception()
                if exc:
                    raise RuntimeError(f"La requête {query.name} a échoué : {exc}")
    finally:
        for query in queries:
            query.stop()
        reporter.close()
        print("Pipeline arrêté proprement (les checkpoints conservent les offsets).", flush=True)
        spark.stop()


if __name__ == "__main__":
    main()
