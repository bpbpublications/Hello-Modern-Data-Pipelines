import json
from pyspark.sql import SparkSession, functions as F, types as T

def load_config(path="./config/config.json"):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)

def main():
    cfg = load_config()

    spark = SparkSession.builder.appName("ClickstreamPipeline").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = load_data(cfg, spark)

    raw = df.select(F.col("value").cast("string").alias("json_str"))

    schema = create_schema(cfg)

    parsed = parse_loaded_data(cfg, raw, schema)

    window_sec = int(cfg["window_ms"] / 1000)
    slide_sec = int(cfg["slide_ms"] / 1000)

    # 1. Count events by URL and type
    url_counts = pro_url_counts_df(cfg, parsed, slide_sec, window_sec)

    # 2. Most active users
    user_counts = pro_user_count_df(cfg, parsed, slide_sec, window_sec)

    # Write outputs
    q1 = start_url_cnt_console_output(cfg, url_counts)

    q1_parquet = start_url_cnt_parquet_output(cfg, url_counts)

    q2 = start_user_cnt_console_output(cfg, user_counts)

    q2_parquet = start_user_cnt_parquet_output(cfg, user_counts)

    q1.awaitTermination()
    q2.awaitTermination()
    q1_parquet.awaitTermination()
    q2_parquet.awaitTermination()


def start_user_cnt_parquet_output(cfg, user_counts):
    return (user_counts.writeStream.outputMode(cfg["output_mode"])
            .format("parquet")
            .option("path", "./data/output/user_counts")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_users_parquet")
            .start())


def start_user_cnt_console_output(cfg, user_counts):
    return (user_counts.writeStream.outputMode(cfg["output_mode"])
            .format("console")
            .option("truncate", "false")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_users")
            .start())


def start_url_cnt_parquet_output(cfg, url_counts):
    return (url_counts.writeStream.outputMode(cfg["output_mode"])
            .format("parquet")
            .option("path", "./data/output/url_counts")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_urls_parquet")
            .start())


def start_url_cnt_console_output(cfg, url_counts):
    return (url_counts.writeStream.outputMode(cfg["output_mode"])
            .format("console")
            .option("truncate", "false")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_urls")
            .start())


def pro_user_count_df(cfg, parsed, slide_sec, window_sec):
    return (parsed
    .groupBy(F.window("event_time", f"{window_sec} seconds", f"{slide_sec} seconds"),
             F.col(cfg["user_field"]))
    .count()
    .select(
        F.date_format("window.start", "HH:mm:ss").alias("window_start"),
        F.date_format("window.end", "HH:mm:ss").alias("window_end"),
        F.col(cfg["user_field"]).alias("user_id"),
        "count"))


def pro_url_counts_df(cfg, parsed, slide_sec, window_sec):
    return (parsed
    .groupBy(F.window("event_time", f"{window_sec} seconds", f"{slide_sec} seconds"),
             F.col(cfg["url_field"]), F.col(cfg["event_field"]))
    .count()
    .select(
        F.date_format("window.start", "HH:mm:ss").alias("window_start"),
        F.date_format("window.end", "HH:mm:ss").alias("window_end"),
        F.col(cfg["url_field"]).alias("url"),
        F.col(cfg["event_field"]).alias("event_type"),
        "count"))


def parse_loaded_data(cfg, raw, schema):
    return (raw.withColumn("json", F.from_json("json_str", schema))
            .selectExpr("json.*")
            .withColumn("event_time", F.to_timestamp("event_time"))
            .withWatermark("event_time", f"{int(cfg['watermark_ms'] / 1000)} seconds"))


def create_schema(cfg):
    return T.StructType([
        T.StructField(cfg["timestamp_field"], T.StringType(), False),
        T.StructField(cfg["user_field"], T.StringType(), False),
        T.StructField(cfg["url_field"], T.StringType(), False),
        T.StructField(cfg["event_field"], T.StringType(), False),
    ])


def load_data(cfg, spark):
    # Read Kafka
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", cfg["kafka_bootstrap"])
          .option("subscribe", cfg["kafka_topic"])
          .option("startingOffsets", cfg["kafka_starting_offsets"])
          .option("failOnDataLoss", "false")
          .load())
    return df


if __name__ == "__main__":
    main()