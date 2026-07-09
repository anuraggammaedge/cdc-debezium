from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    TimestampType,
    LongType,
)
from pyspark.sql.functions import (
    col,
    lit,
    row_number,
    desc
)
from delta.tables import DeltaTable
from pyspark.sql.window import Window

builder = (
    SparkSession.builder.appName("customers_scd3")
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
        StructField("customer_id", IntegerType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("email", StringType()),
        # Current value
        StructField("city", StringType()),
        # Previous value
        StructField("previous_city", StringType()),
        StructField("updated_at", TimestampType()),
        StructField("created_at", TimestampType()),
        StructField("lsn", LongType()),
        StructField("transaction_id", LongType()),
        StructField("operation", StringType()),
    ]
)

history_path = "delta/gold/customers_scd3"

if not DeltaTable.isDeltaTable(spark, history_path):
    (
        spark.createDataFrame([], history_schema)
        .write.format("delta")
        .mode("overwrite")
        .save(history_path)
    )
    print("History scd3 table created.")
else:
    print("History scd3 Table already exists.")


def process_batch(batch_df, batch_id):

    print(f"Processing Batch : {batch_id}")

    if batch_df.isEmpty():
        return

    scd3_table = DeltaTable.forPath(spark, history_path)

    creates = (
        batch_df.filter(col("operation") == "c")
        .dropDuplicates(["lsn"])
        .select(
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "created_at",
            "lsn",
            "transaction_id",
            "operation",
            col("source_timestamp").alias("updated_at"),
        )
        .withColumn("previous_city", lit(None).cast("string"))
    )

    if not creates.isEmpty():
        (creates.write.format("delta").mode("append").save(history_path))

    
    updates = batch_df.filter(col("operation") == "u").dropDuplicates(["lsn"])

    window = Window.partitionBy("customer_id").orderBy(desc("lsn"))

    updates = (
        updates
        .withColumn("rn", row_number().over(window))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    if not updates.isEmpty():
        current = (
            spark.read.format("delta")
            .load(history_path)
            .select("customer_id", col("city").alias("current_city"))
        )

        updates = updates.alias("u").join(current.alias("c"), "customer_id", "left")

        updates = updates.filter(
            col("current_city").isNull() | (col("city") != col("current_city"))
        ).drop("current_city")

        (
            scd3_table.alias("t")
            .merge(updates.alias("s"), "t.customer_id = s.customer_id")
            .whenMatchedUpdate(
                set={
                    "previous_city": "t.city",
                    "city": "s.city",
                    "updated_at": "s.source_timestamp",
                    "lsn": "s.lsn",
                    "transaction_id": "s.transaction_id",
                    "operation": "s.operation",
                }
            )
            .execute()
        )

    deletes = batch_df.filter(col("operation") == "d").dropDuplicates(["lsn"])

    if not deletes.isEmpty():
        (
            scd3_table.alias("t")
            .merge(deletes.alias("d"), "t.customer_id = d.customer_id")
            .whenMatchedDelete()
            .execute()
        )


silver_df = spark.readStream.format("delta").load("delta/silver_customers")

query = (
    silver_df.writeStream.foreachBatch(process_batch)
    .option("checkpointLocation", "checkpoints/customers_scd3")
    .start()
)

query.awaitTermination()
