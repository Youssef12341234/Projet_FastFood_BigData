"""Éléments partagés par les jobs Structured Streaming des Parties 5 et 6."""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "orders"
LAKE = "s3a://lake"

BRONZE_ORDERS_RAW = f"{LAKE}/bronze/orders_raw"
BRONZE_RESTAURANTS = f"{LAKE}/bronze/restaurants.json"
SILVER_ORDERS_CLEAN = f"{LAKE}/silver/orders_clean"
GOLD_KPI_CITY_10MIN = f"{LAKE}/gold/kpi_city_10min"
CHECKPOINTS = f"{LAKE}/checkpoints"

# Même schéma que la Partie 3 (StructType explicite, sans inférence).
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), False),
    StructField("status", StringType(), False),
    StructField("amount_mad", DoubleType(), False),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", StringType(), True),
])

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("restaurant_name", StringType(), False),
    StructField("category", StringType(), False),
])


def build_spark(app_name: str) -> SparkSession:
    """SparkSession reliée au Master, à MinIO (S3A) et à Delta Lake.

    Les JAR (Kafka, Delta, hadoop-aws) sont fournis par jobs/submit.sh via --packages.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka(spark: SparkSession, starting_offsets: str = "latest", group_id: str = None) -> DataFrame:
    """Source Kafka brute : key, value (binaire), topic, partition, offset, timestamp."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", 20000)
        .option("failOnDataLoss", "false")
    )
    if group_id:
        # Nom de consumer group lisible dans kafka-consumer-groups.sh.
        reader = reader.option("kafka.group.id", group_id)
    return reader.load()


def parse_orders(raw: DataFrame) -> DataFrame:
    """value JSON -> colonnes typées ; event_time converti en timestamp."""
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("o.*", "kafka_partition", "kafka_offset", "kafka_timestamp")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )


def distance_band(column: str = "distance_km"):
    """Version native (when/otherwise) de la Partie 3, optimisable par Catalyst."""
    return (
        F.when(F.col(column) < 2, "court")
        .when(F.col(column) <= 5, "moyen")
        .otherwise("long")
    )
