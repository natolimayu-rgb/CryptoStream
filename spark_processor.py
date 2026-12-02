# Author: Natoli Mayu
# CSCI 312 - Final Task
# Apache Spark and Kafka Integration

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StringType, DoubleType
)

spark = SparkSession.builder \
    .appName("CryptoPriceStreaming") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType() \
    .add("timestamp", StringType()) \
    .add("symbol", StringType()) \
    .add("price", DoubleType()) \
    .add("currency", StringType())

raw_data = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto-prices") \
    .option("startingOffsets", "earliest") \
    .load()

prices = raw_data.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

prices = prices.filter(
    col("price").isNotNull() & (col("price") > 0)
)

query = prices.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
