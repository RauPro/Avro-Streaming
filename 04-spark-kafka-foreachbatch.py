# spark_kafka_foreachbatch_data.py
import io
import os

from fastavro import parse_schema, schemaless_reader
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit, udf
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

# Ensure local "data" directory exists
os.makedirs("data", exist_ok=True)

spark = (
    SparkSession.builder
    .appName("kafka-foreachBatch-data")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

# ----- Paths -----
checkpoint  = "./checkpoint_hsutest"
output_path = "./data"   # local directory for Parquet files

# 1) Kafka source
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "hsudemo")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 100)  # ~100 records per micro-batch
    .load()
)

# 2) Parse Avro payload using fastavro
spark_schema = StructType([
    StructField("user",   StringType(), True),
    StructField("event",  StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("ts",     LongType(),   True)
])

avro_schema_dict = {
    "type": "record",
    "name": "HsudemoEvent",
    "namespace": "labo6",
    "fields": [
        {"name": "user", "type": "string"},
        {"name": "event", "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "ts", "type": "long"},
    ],
}

parsed_avro_schema = parse_schema(avro_schema_dict)


def _decode_avro(value: bytes):
    if value is None:
        return None
    with io.BytesIO(value) as buffer:
        return schemaless_reader(buffer, parsed_avro_schema)


decode_avro_udf = udf(_decode_avro, spark_schema)


parsed = raw.select(
    decode_avro_udf(col("value")).alias("data"),
    col("topic"), col("partition"), col("offset"), col("timestamp").alias("kafka_ts")
).where(col("data").isNotNull()).select(
    col("data.*"),
    col("topic"), col("partition"), col("offset"), col("kafka_ts")
)

# 3) foreachBatch writer
def write_batch(batch_df, batch_id: int):
    out = (batch_df
           .withColumn("batch_id", lit(batch_id))
           .withColumn("ingest_ts", current_timestamp()))

    (out.write
        .mode("append")
        .partitionBy("batch_id")   # one folder per batch
        .parquet(output_path))

# 4) Start query
query = (
    parsed.writeStream
    .foreachBatch(write_batch)
    .outputMode("append")
    .option("checkpointLocation", checkpoint)
    .start()
)

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("Stopping streaming query…")
    query.stop()
finally:
    spark.stop()