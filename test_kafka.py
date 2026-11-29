
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("KafkaConnectorTest").getOrCreate()

df = (spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "crime_clean")
    .option("startingOffsets", "earliest")
    .load())

df.selectExpr("CAST(value AS STRING) AS message").show(3, truncate=False)

spark.stop()
