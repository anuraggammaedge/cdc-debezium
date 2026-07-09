from pyspark.sql import SparkSession
from pyspark.sql.functions import col

builder = (
    SparkSession.builder.appName("bronze_pipeline")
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

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9093")
    .option("subscribe", "inventory.public.customers")
    .option("startingOffsets", "earliest")
    .load()
)

bronze_df = df.select(
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("value"),
)

bronze_df.printSchema()

query = (
    bronze_df.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", "checkpoints/bronze_customers")
    .trigger(processingTime="10 seconds")
    .start("delta/bronze_customers")
)

query.awaitTermination()
