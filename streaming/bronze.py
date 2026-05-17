"""Bronze ingest — Debezium CDC topics → Iceberg bronze tables.

The Debezium Postgres connector publishes one topic per source table, e.g.
  shop.public.customers
  shop.public.products
  shop.public.orders
  shop.public.order_items
  shop.public.outbox

After the `unwrap` SMT in cdc/postgres-connector.json:
  * Message value is the AFTER row image (or a tombstoned delete with
    __deleted=true), flattened — no nested before/after/source envelope
  * `__op` carries the CDC op: c=create, u=update, d=delete, r=snapshot
  * `__source_ts_ms`, `__source_lsn`, `__source_snapshot`, `__source_table`
    add lineage

We append every message to bronze tables partitioned by source table — no
upsert/merge yet. Silver (in dbt) collapses to current state via SCD2-style
window functions on (PK, __source_lsn).
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_INTERNAL", "redpanda:9092")
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "shop")
TOPICS = ",".join([
    f"{TOPIC_PREFIX}.public.customers",
    f"{TOPIC_PREFIX}.public.products",
    f"{TOPIC_PREFIX}.public.orders",
    f"{TOPIC_PREFIX}.public.order_items",
    f"{TOPIC_PREFIX}.public.outbox",
])

S3_ENDPOINT = os.getenv("S3_ENDPOINT_INTERNAL", "http://minio:9000")
S3_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET = os.getenv("S3_SECRET_KEY", "minioadmin")
WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3a://lakehouse/warehouse")
CHECKPOINT = "s3a://checkpoints/bronze/cdc"
BRONZE_TABLE = "lakehouse.bronze.cdc_events"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("retail-cdc-bronze")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", WAREHOUSE)
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
            kafka_topic     STRING,
            kafka_partition INT,
            kafka_offset    LONG,
            kafka_ts        TIMESTAMP,
            source_table    STRING,
            op              STRING,
            source_lsn      LONG,
            source_ts       TIMESTAMP,
            is_snapshot     BOOLEAN,
            payload_json    STRING,
            ingest_ts       TIMESTAMP,
            ingest_date     DATE
        )
        USING iceberg
        PARTITIONED BY (source_table, days(ingest_date))
        TBLPROPERTIES (
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd',
            'write.target-file-size-bytes' = '134217728'
        )
    """)

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribePattern", "shop\\.public\\..*")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50_000)
        .option("failOnDataLoss", "false")
        .load()
    )

    decoded = (
        raw.select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").cast("int").alias("kafka_partition"),
            F.col("offset").cast("long").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("value").cast(StringType()).alias("payload_json"),
        )
        .withColumn("payload", F.from_json(F.col("payload_json"),
            "MAP<STRING, STRING>"))  # loose typing — silver re-parses per table
        # Debezium's `unwrap` SMT adds the bare `table` field as `__table` (not
        # `__source_table` like the dotted source.X fields). Easy to miss.
        .withColumn("source_table", F.element_at("payload", "__table"))
        .withColumn("op", F.element_at("payload", "__op"))
        .withColumn("source_lsn", F.element_at("payload", "__source_lsn").cast("long"))
        .withColumn("source_ts",
            (F.element_at("payload", "__source_ts_ms").cast("long") / 1000).cast("timestamp"))
        .withColumn("is_snapshot",
            F.element_at("payload", "__source_snapshot") == F.lit("true"))
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("ingest_date", F.current_date())
        # Final projection matches the Iceberg table column order exactly.
        .select(
            "kafka_topic", "kafka_partition", "kafka_offset", "kafka_ts",
            "source_table", "op", "source_lsn", "source_ts", "is_snapshot",
            "payload_json", "ingest_ts", "ingest_date",
        )
    )

    q = (
        decoded.writeStream
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .toTable(BRONZE_TABLE)
    )
    print(f"[bronze] streaming → {BRONZE_TABLE}  topics={TOPICS}", flush=True)
    q.awaitTermination()


if __name__ == "__main__":
    main()
