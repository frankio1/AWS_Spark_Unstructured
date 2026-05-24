import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType

# 1. Background System Permissions & Packages
os.environ["HADOOP_HOME"] = "C:\\hadoop"
# Bundling packages here ensures stable resolution on Windows machines
os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 "
    "--driver-java-options \"--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED\" "
    "pyspark-shell"
)


def create_spark_connection():
    s_conn = None
    try:
        s_conn = (SparkSession.builder
                  .appName('SparkDataStreaming')
                  .config('spark.ivy.repo.directory', os.path.join(os.getcwd(), 'ivy_cache'))
                  .getOrCreate())
        s_conn.sparkContext.setLogLevel("ERROR")
        print("Spark cluster connection created successfully!")
    except Exception as e:
        logging.error(f"Couldn't create the spark session due to exception: {e}")
    return s_conn


def connect_to_kafka(spark_conn):
    spark_df = None
    try:
        spark_df = spark_conn.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "unstructured_data") \
            .option("startingOffsets", "earliest") \
            .load()
        print("Successfully connected to the streaming data source!")
    except Exception as e:
        logging.warning(f"kafka dataframe could not be created because: {e}")
    return spark_df


def create_selection_from_kafka(spark_df):
    schema = StructType([
        StructField("id", StringType(), True),
        StructField("device_name", StringType(), True),
        StructField("status", StringType(), True),
        StructField("timestamp", StringType(), True)
    ])

    # Ensure the code below aligns exactly with the 4-space indentation standard
    unpacked_df = spark_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col('value'), schema).alias('data')).select("data.*")

    # This filter captures only the critical ERROR logs
    analytical_df = unpacked_df.filter(col("status") == "ERROR")

    print("Data structure schema and analytical filters successfully applied!")
    return analytical_df

if __name__ == "__main__":
        spark_conn = create_spark_connection()

        if spark_conn is not None:
            spark_df = connect_to_kafka(spark_conn)

            if spark_df is not None:
                # 1. Transform the incoming data
                transformed_df = create_selection_from_kafka(spark_df)

                # 2. Set up the local checkpoint directory
                checkpoint_dir = os.path.join(os.getcwd(), "spark_checkpoints")

                # 3. Create and start the streaming query chain properly
                query = transformed_df.writeStream \
                    .format("console") \
                    .option("checkpointLocation", checkpoint_dir) \
                    .option("truncate", "false") \
                    .outputMode("append") \
                    .start()

                # 4. Keep the stream alive
                query.awaitTermination()





