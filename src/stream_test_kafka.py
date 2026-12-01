"""
Part 2 - test: can Spark Structured Streaming read our Kafka topic?

Reads the topic train-stops and prints every new message for about one minute.
The Spark-Kafka connector is downloaded the first time (saved in .ivy2/, not in Git).

  docker compose up -d kafka
  docker compose run --rm pipeline python src/stream_test_kafka.py
"""
import os
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "train-stops"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"   # same version as PySpark

spark = (SparkSession.builder.appName("stream_test_kafka")
         .master("local[*]")
         .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
         .config("spark.jars.packages", KAFKA_PACKAGE)
         .config("spark.jars.ivy", str(ROOT / ".ivy2"))
         .config("spark.sql.session.timeZone", "Europe/Zurich")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

messages = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .load()
            .selectExpr("CAST(value AS STRING) AS message", "timestamp AS kafka_time", "partition", "offset"))

query = (messages.writeStream.format("console")
         .option("truncate", False)
         .trigger(processingTime="5 seconds")
         .start())

print(f"Reading {TOPIC} from {KAFKA} for 60 seconds. Send messages from another window.")
query.awaitTermination(60)
query.stop()
spark.stop()
print("Test finished.")