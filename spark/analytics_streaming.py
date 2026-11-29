import os
import psycopg2

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    count,
    sum,
    when,
    lit,
    lower,
    trim
)
from pyspark.sql.types import StructType, StructField, StringType


spark = (
    SparkSession.builder
    .appName("CrimeStreamingAnalytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


schema = StructType([
    StructField("primary_type", StringType(), True),
    StructField("arrest", StringType(), True),
    StructField("domestic", StringType(), True)
])


kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "crime_clean")
    .option("startingOffsets", "earliest")
    .load()
)


parsed_df = (
    kafka_df
    .select(
        from_json(
            col("value").cast("string"),
            schema
        ).alias("data")
    )
    .select("data.*")
    .filter(col("primary_type").isNotNull())
)


def write_analytics(batch_df, batch_id):

    analytics_df = (
        batch_df
        .groupBy("primary_type")
        .agg(
            count("*").alias("total_crimes"),

            sum(
                when(
                    lower(trim(col("arrest"))) == "true",
                    1
                ).otherwise(0)
            ).alias("arrests"),

            sum(
                when(
                    lower(trim(col("domestic"))) == "true",
                    1
                ).otherwise(0)
            ).alias("domestic_crimes")
        )
        .withColumn("batch_id", lit(batch_id).cast("long"))
        .select(
            "batch_id",
            "primary_type",
            "total_crimes",
            "arrests",
            "domestic_crimes"
        )
    )

    url = "jdbc:postgresql://localhost:5432/crime_db"
    user = "postgres"
    password = os.environ["PG_PASSWORD"]

    connection = None

    try:
        connection = psycopg2.connect(
            host="localhost",
            database="crime_db",
            user=user,
            password=password
        )

        cursor = connection.cursor()

        cursor.execute(
            """
            DELETE FROM public.crime_streaming_analytics
            WHERE batch_id = %s
            """,
            (batch_id,)
        )

        connection.commit()

        cursor.close()
        connection.close()
        connection = None

        (
            analytics_df.write
            .format("jdbc")
            .option("url", url)
            .option("dbtable", "public.crime_streaming_analytics")
            .option("user", user)
            .option("password", password)
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

        print(f"Analytics batch {batch_id} saved successfully")

    except Exception:
        if connection is not None:
            connection.rollback()
            connection.close()

        raise


query = (
    parsed_df.writeStream
    .foreachBatch(write_analytics)
    .option(
        "checkpointLocation",
        "E:/crime-project/spark/checkpoints/crime_analytics"
    )
    .start()
)

query.awaitTermination()