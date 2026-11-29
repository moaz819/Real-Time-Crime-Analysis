import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, lower, trim, expr
from pyspark.sql.types import StructType, StructField, StringType

spark = (
    SparkSession.builder
    .appName("CrimeRealTimeStreaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("id", StringType()),
    StructField("case_number", StringType()),
    StructField("date", StringType()),
    StructField("primary_type", StringType()),
    StructField("description", StringType()),
    StructField("location_description", StringType()),
    StructField("arrest", StringType()),
    StructField("domestic", StringType()),
    StructField("district", StringType()),
    StructField("ward", StringType()),
    StructField("community_area", StringType()),
    StructField("latitude", StringType()),
    StructField("longitude", StringType())
])

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "crime_clean")
    .option("startingOffsets", "earliest")
    .load()
)

crimes = (
    raw_stream
    .selectExpr("CAST(value AS STRING) AS json_data")
    .select(from_json(col("json_data"), schema).alias("crime"))
    .select("crime.*")
    .withColumn(
        "crime_time",
        to_timestamp(col("date"), "MM/dd/yyyy hh:mm:ss a")
    )
    .withColumn("arrest", lower(trim(col("arrest"))) == "true")
    .withColumn("domestic", lower(trim(col("domestic"))) == "true")
     .withColumn("latitude", expr("try_cast(latitude AS DOUBLE)"))
    .withColumn("longitude", expr("try_cast(longitude AS DOUBLE)"))
    .filter(col("id").isNotNull() & col("crime_time").isNotNull())
)

def write_to_postgres(batch_df, batch_id):

    postgres_df = batch_df.select(
        col("id").cast("long").alias("id"),
        col("case_number"),
        col("crime_time"),
        col("primary_type"),
        col("description"),
        col("location_description"),
        col("arrest"),
        col("domestic"),
        col("district"),
        col("ward"),
        col("community_area"),
        col("latitude"),
        col("longitude")
    )

    postgres_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5432/crime_db") \
        .option("dbtable", "crimes") \
        .option("user", "postgres") \
        .option("password", os.environ["PG_PASSWORD"]) \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()


query = (
    crimes.writeStream
    .foreachBatch(write_to_postgres)
    .outputMode("append")
    .option("checkpointLocation", "E:/crime-project/spark/checkpoints/crime_stream")
    .start()
)

query.awaitTermination()