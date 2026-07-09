from pyspark.sql.types import *

customer_schema = StructType([
    StructField("customer_id", IntegerType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("email", StringType()),
    StructField("city", StringType()),
    StructField("created_at", LongType())
])

source_schema = StructType([
    StructField("db", StringType()),
    StructField("schema", StringType()),
    StructField("table", StringType()),
    StructField("lsn", LongType()),
    StructField("txId", LongType()),
    StructField("ts_ms", LongType())
])

payload_schema = StructType([
    StructField("before", customer_schema),
    StructField("after", customer_schema),
    StructField("source", source_schema),
    StructField("op", StringType()),
    StructField("ts_ms", LongType())
])

debezium_schema = StructType([
    StructField("payload", payload_schema)
])