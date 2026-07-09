from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    from_json,
    when,
    coalesce,
    from_unixtime,
)
from schema import debezium_schema

builder = (
    SparkSession.builder.appName("silver_pipeline")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        ",".join(
            [
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
                "org.apache.spark:spark-avro_2.12:3.5.1",
                "io.delta:delta-spark_2.12:3.2.0",
            ]
        ),
    )
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
)

spark = builder.getOrCreate()

bronze_df = (
    spark.readStream
    .format("delta")
    .load("delta/bronze_customers")
)

parsed_df = bronze_df.withColumn(
    "cdc",
    from_json(col("value"), debezium_schema).alias("cdc")
)

normalized_df = parsed_df.withColumn(
    "record",
    when(
        col("cdc.payload.op") == "d",
        col("cdc.payload.before")
    ).otherwise(
        col("cdc.payload.after")
    )
)

silver_df = normalized_df.select(

    # Business columns
    col("record.customer_id").alias("customer_id"),
    col("record.first_name").alias("first_name"),
    col("record.last_name").alias("last_name"),
    col("record.email").alias("email"),
    col("record.city").alias("city"),

    # CDC metadata
    col("cdc.payload.op").alias("operation"),

    col("cdc.payload.source.db").alias("database"),
    col("cdc.payload.source.schema").alias("schema"),
    col("cdc.payload.source.table").alias("table"),

    col("cdc.payload.source.txId").alias("transaction_id"),
    col("cdc.payload.source.lsn").alias("lsn"),

    # timestamps
    (
        col("record.created_at") / 1000000
    ).cast("timestamp").alias("created_at"),

    (
        col("cdc.payload.source.ts_ms") / 1000
    ).cast("timestamp").alias("source_timestamp"),

    (
        col("cdc.payload.ts_ms") / 1000
    ).cast("timestamp").alias("connector_timestamp"),

    col("kafka_timestamp"),

    # Kafka metadata
    col("topic"),
    col("partition"),
    col("offset")
)

silver_df.printSchema()

query = (

    silver_df.writeStream

    .format("delta")

    .outputMode("append")

    .option(

        "checkpointLocation",

        "checkpoints/silver_customers"

    )

    .trigger(processingTime="10 seconds")

    .start("delta/silver_customers")

)

query.awaitTermination()