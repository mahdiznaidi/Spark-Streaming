# Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def main():
    # TODO 2: Create a SparkSession
    spark = SparkSession.builder.appName("KafkaSparkStreamingLab").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # TODO 3: Define Kafka connection parameters
    kafka_bootstrap_servers = "kafka:29092"   # depuis le container spark
    kafka_topic = "spark_events"

    # TODO 4: Read data from Kafka as a streaming DataFrame
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    # TODO 5: Inspect the schema of the streaming DataFrame
    df_kafka.printSchema()

    # TODO 6: Convert the Kafka message value from bytes to string
    df_values = df_kafka.select(col("value").cast("string").alias("message"))

    # TODO 7: Apply a simple transformation (ex: filter messages containing "error")
    df_filtered = df_values.filter(col("message").contains("error"))

    # TODO 8: Write the streaming output
    query = (
        df_filtered.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .start()
    )

    # TODO 9: Keep the streaming query running
    query.awaitTermination()

    # TODO 10: Gracefully stop the Spark session
    spark.stop()


if __name__ == "__main__":
    main()
