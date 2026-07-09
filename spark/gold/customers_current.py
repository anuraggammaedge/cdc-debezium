from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
from pyspark.sql.functions import col, desc, row_number
from delta.tables import DeltaTable

builder = (
    SparkSession.builder.appName("customers_current")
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

schema = StructType(
    [
        StructField("customer_id", IntegerType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("email", StringType()),
        StructField("city", StringType()),
        StructField("created_at", TimestampType()),
    ]
)

gold_path = "delta/gold/customers_current"

if not DeltaTable.isDeltaTable(spark, gold_path):
    print("Creating Gold Delta Table...")

    (
        spark.createDataFrame([], schema)
        .write
        .format("delta")
        .mode("overwrite")
        .save(gold_path)
    )

else:
    print("Gold table already exists.")


def process_batch(batch_df, batch_id):
    print(f"Processing batch: {batch_id}")

    if batch_df.isEmpty():
        return

    gold_table = DeltaTable.forPath(spark, gold_path)

    # Deletes
    deletes = (
        batch_df
        .filter(col("operation") == "d")
        .select("customer_id")
        .dropDuplicates(["customer_id"])
    )

    (
        gold_table.alias("t")
        .merge(
            deletes.alias("s"),
            "t.customer_id = s.customer_id",
        )
        .whenMatchedDelete()
        .execute()
    )

    # Latest Inserts & Updates only

    window = (
        Window.partitionBy("customer_id")
        .orderBy(desc("lsn"))
    )

    
    upserts = (
        batch_df
        .filter(col("operation").isin("c", "u"))
        .withColumn("rn", row_number().over(window))
        .filter(col("rn") == 1)
        .drop("rn")
    )
    (
        gold_table.alias("t")
        .merge(
            upserts.alias("s"),
            "t.customer_id = s.customer_id",
        )
        .whenMatchedUpdate(
            set={
                "first_name": "s.first_name",
                "last_name": "s.last_name",
                "email": "s.email",
                "city": "s.city",
                "created_at": "s.created_at",
            }
        )
        .whenNotMatchedInsert(
            values={
                "customer_id": "s.customer_id",
                "first_name": "s.first_name",
                "last_name": "s.last_name",
                "email": "s.email",
                "city": "s.city",
                "created_at": "s.created_at",
            }
        )
        .execute()
    )

    print("Batch processed successfully.")


silver_df = spark.readStream.format("delta").load("delta/silver_customers")

query = (
    silver_df.writeStream.foreachBatch(process_batch)
    .option("checkpointLocation", "checkpoints/gold_customers_current")
    .start()
)

query.awaitTermination()
