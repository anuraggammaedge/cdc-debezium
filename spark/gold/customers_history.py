from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    TimestampType,
    BooleanType,
    LongType,
)
from pyspark.sql.functions import col, lit, sha2, concat_ws, row_number, desc, expr
from delta.tables import DeltaTable
from pyspark.sql.window import Window

builder = (
    SparkSession.builder.appName("customers_history")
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

history_schema = StructType(
    [
        StructField("history_id", StringType()),
        StructField("customer_id", IntegerType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("email", StringType()),
        StructField("city", StringType()),
        StructField("effective_from", TimestampType()),
        StructField("effective_to", TimestampType()),
        StructField("is_current", BooleanType()),
        StructField("created_at", TimestampType()),
        StructField("lsn", LongType()),
        StructField("transaction_id", LongType()),
        StructField("operation", StringType()),
        StructField("business_hash", StringType()),
    ]
)

history_path = "delta/gold/customers_history"

if not DeltaTable.isDeltaTable(spark, history_path):
    (
        spark.createDataFrame([], history_schema)
        .write.format("delta")
        .mode("overwrite")
        .save(history_path)
    )
    print("History table created.")
else:
    print("History Table already exists.")

# spark.read.format("delta").load("delta/gold/customers_history").show()

## Batch processes


def process_batch(batch_df, batch_id):

    print(f"Processing Batch : {batch_id}")

    if batch_df.isEmpty():
        return

    history_table = DeltaTable.forPath(spark, history_path)

    # only create (c) events
    creates = (
        batch_df.filter(col("operation") == "c")
        .dropDuplicates(["lsn"])
        .select(
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            col("source_timestamp").alias("effective_from"),
            "created_at",
            "lsn",
            "transaction_id",
            "operation",
        )
        .withColumn("history_id", expr("uuid()"))
        .withColumn("effective_to", lit(None).cast("timestamp"))
        .withColumn("is_current", lit(True))
        .withColumn(
            "business_hash",
            sha2(
                concat_ws(
                    "||", col("first_name"), col("last_name"), col("email"), col("city")
                ),
                256,
            ),
        )
    )
    if not creates.isEmpty():
        creates.write.option("mergeSchema", "true").format("delta").mode("append").save(
            history_path
        )

    # handling update operation
    updates = (
        batch_df.filter(col("operation") == "u")
        .dropDuplicates(["lsn"])
        .withColumn(
            "business_hash",
            sha2(
                concat_ws(
                    "||", col("first_name"), col("last_name"), col("email"), col("city")
                ),
                256,
            ),
        )
    )
    if not updates.isEmpty():
        current_records = (
            spark.read.format("delta")
            .load(history_path)
            .filter(col("is_current") == True)
            .select("customer_id", col("business_hash").alias("current_hash"))
        )

        updated_with_hash = updates.alias("u").join(
            current_records.alias("c"), on="customer_id", how="left"
        )

        change_updates = updated_with_hash.filter(
            col("current_hash").isNull() | (col("business_hash") != col("current_hash"))
        ).drop("current_hash")

        window = Window.partitionBy("customer_id").orderBy(desc("lsn"))
        change_updates = (
            change_updates.withColumn("rn", row_number().over(window))
            .filter(col("rn") == 1)
            .drop("rn")
        )

        if not change_updates.isEmpty():
            change_updates.groupBy("customer_id").count().show()
            (
                history_table.alias("t")
                .merge(
                    change_updates.alias("s"),
                    "t.customer_id = s.customer_id AND t.is_current = true",
                )
                .whenMatchedUpdate(
                    set={"effective_to": "s.source_timestamp", "is_current": "false"}
                )
                .execute()
            )
            new_versions = (
                change_updates.select(
                    "customer_id",
                    "first_name",
                    "last_name",
                    "email",
                    "city",
                    col("source_timestamp").alias("effective_from"),
                    "created_at",
                    "lsn",
                    "transaction_id",
                    "operation",
                    "business_hash",
                )
                .withColumn("history_id", expr("uuid()"))
                .withColumn("effective_to", lit(None).cast("timestamp"))
                .withColumn("is_current", lit(True))
            )

            (new_versions.write.option("mergeSchema", "true").format("delta").mode("append").save(history_path))

    # handling delete operation
    deletes = batch_df.filter(col("operation") == "d").dropDuplicates(["lsn"])
    if not deletes.isEmpty():
        (
            history_table.alias("t")
            .merge(
                deletes.alias("d"),
                "t.customer_id = d.customer_id AND t.is_current = true",
            )
            .whenMatchedUpdate(
                set={"effective_to": "d.source_timestamp", "is_current": "false"}
            )
            .execute()
        )

    print("Processing Batch Done")


silver_df = spark.readStream.format("delta").load("delta/silver_customers")

query = (
    silver_df.writeStream.foreachBatch(process_batch)
    .option("checkpointLocation", "checkpoints/customers_history")
    .start()
)

query.awaitTermination()
