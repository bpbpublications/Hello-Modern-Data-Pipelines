import json
from pyspark.sql import Window, SparkSession, functions as F, types as T

def load_config(path="./config/config.json"):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)

# FEATURE: Top URLs per user (Top-N)
def pro_top_urls_per_user(cfg, parsed, slide_sec, window_sec):
    base = (
        parsed.groupBy(
            F.window("event_time", f"{window_sec} seconds", f"{slide_sec} seconds"),
            F.col(cfg["user_field"]),
            F.col(cfg["url_field"])
        )
        .count()
    )
    return base

def start_top_urls_user_parquet(cfg, df):
    top_n = int(cfg.get("top_n", 5))
    out_path = "./data/output/top_urls_per_user"

    def per_batch(batch_df, batch_id):
        w = Window.partitionBy("window", cfg["user_field"]).orderBy(
            F.desc("count"), F.asc(cfg["url_field"])
        )
        out = (
            batch_df.withColumn("rn", F.row_number().over(w))
            .where(F.col("rn") <= top_n)
            .select(
                F.date_format("window.start", "HH:mm:ss").alias("window_start"),
                F.date_format("window.end", "HH:mm:ss").alias("window_end"),
                F.col(cfg["user_field"]).alias("user_id"),
                F.col(cfg["url_field"]).alias("url"),
                "count",
                "rn"
            )
        )
        out.write.mode("append").parquet(out_path)

    writer = (((df.writeStream
              .foreachBatch(per_batch))
              .outputMode("update"))
              .option("checkpointLocation", cfg["checkpoint_location"] + "_top_urls_user_parquet"))

    writer = apply_trigger(cfg, writer)

    return writer.start()


# FEATURE: URL conversion rate = purchases / views
def pro_url_conversion(cfg, parsed, slide_sec, window_sec):
    counts = (parsed
              .groupBy(
        F.window("event_time", f"{window_sec} seconds", f"{slide_sec} seconds"),
        F.col(cfg["url_field"]), F.col(cfg["event_field"]))
              .count())

    wide = (counts
            .groupBy("window", cfg["url_field"])
            .pivot(cfg["event_field"], ["view","purchase"])
            .agg(F.first("count")).na.fill(0))

    return (wide
    .withColumn("conversion_rate",
                F.when(F.col("view") > 0, F.col("purchase") / F.col("view")).otherwise(F.lit(0.0)))
    .select(
        F.date_format("window.start","HH:mm:ss").alias("window_start"),
        F.date_format("window.end","HH:mm:ss").alias("window_end"),
        F.col(cfg["url_field"]).alias("url"),
        F.col("view").alias("view_count"),
        F.col("purchase").alias("purchase_count"),
        F.round("conversion_rate",4).alias("conversion_rate")))

def start_url_conv_parquet(cfg, df):
    writer = (df.writeStream.outputMode(cfg["output_mode"]).format("parquet")
            .option("path","./data/output/url_conversion")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_url_conv_parquet"))
    writer = apply_trigger(cfg, writer)
    return writer.start()

# FEATURE: Category revenue and units from purchases
def pro_category_sales(cfg, parsed, slide_sec, window_sec):
    purchases = parsed.filter(F.col(cfg["event_field"]) == F.lit("purchase"))
    return (purchases
    .groupBy(
        F.window("event_time", f"{window_sec} seconds", f"{slide_sec} seconds"),
        F.col("category"))
    .agg(
        F.sum(F.coalesce(F.col("price"), F.lit(0.0))).alias("revenue"),
        F.count(F.lit(1)).alias("units"))
    .select(
        F.date_format("window.start","HH:mm:ss").alias("window_start"),
        F.date_format("window.end","HH:mm:ss").alias("window_end"),
        F.col("category"),
        F.round("revenue",2).alias("revenue"),
        F.col("units")))

def start_cat_sales_parquet(cfg, df):
    writer = (df.writeStream.outputMode(cfg["output_mode"]).format("parquet")
            .option("path","./data/output/category_sales")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_cat_sales_parquet"))
    writer = apply_trigger(cfg, writer)
    return writer.start()

# FEATURE: Add-to-cart rate and cart abandonment by URL
def pro_cart_metrics(cfg, parsed, slide_sec, window_sec):
    counts = (parsed
              .groupBy(
        F.window("event_time", f"{window_sec} seconds", f"{slide_sec} seconds"),
        F.col(cfg["url_field"]), F.col(cfg["event_field"]))
              .count())

    wide = (counts
            .groupBy("window", cfg["url_field"])
            .pivot(cfg["event_field"], ["view","add_to_cart","purchase"])
            .agg(F.first("count")).na.fill(0))

    result = (wide
    .withColumn("add_to_cart_rate",
                F.when(F.col("view") > 0, F.col("add_to_cart") / F.col("view")).otherwise(F.lit(0.0)))
    .withColumn("cart_abandonment",
                F.when(F.col("add_to_cart") > 0, (F.col("add_to_cart") - F.col("purchase")) / F.col("add_to_cart")).otherwise(F.lit(0.0)))
    .select(
        F.date_format("window.start","HH:mm:ss").alias("window_start"),
        F.date_format("window.end","HH:mm:ss").alias("window_end"),
        F.col(cfg["url_field"]).alias("url"),
        F.col("view").alias("view_count"),
        F.col("add_to_cart").alias("add_to_cart_count"),
        F.col("purchase").alias("purchase_count"),
        F.round("add_to_cart_rate",4).alias("add_to_cart_rate"),
        F.round("cart_abandonment",4).alias("cart_abandonment")))
    return result

def start_cart_metrics_parquet(cfg, df):
    writer = (df.writeStream.outputMode(cfg["output_mode"]).format("parquet")
            .option("path","./data/output/cart_metrics")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_cart_metrics_parquet"))
    writer = apply_trigger(cfg, writer)
    return writer.start()

# FEATURE: Session funnel metrics view -> add_to_cart -> purchase
def pro_session_funnels(cfg, parsed):
    gap = int(cfg.get("session_gap_seconds", 900))  # 15 minutes default
    sess = (parsed
            .groupBy(F.session_window("event_time", f"{gap} seconds"), F.col(cfg["user_field"]))
            .agg(F.collect_set(F.col(cfg["event_field"])).alias("events")))

    return (sess
    .select(
        F.date_format(F.col("session_window.start"),"HH:mm:ss").alias("session_start"),
        F.date_format(F.col("session_window.end"),"HH:mm:ss").alias("session_end"),
        F.col(cfg["user_field"]).alias("user_id"),
        F.array_contains("events","view").alias("has_view"),
        F.array_contains("events","add_to_cart").alias("has_add"),
        F.array_contains("events","purchase").alias("has_purchase")))


def start_session_funnels_parquet(cfg, df):
    writer = (df.writeStream.outputMode("append").format("parquet")
            .option("path","./data/output/session_funnels")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_session_funnels_parquet"))
    writer = apply_trigger(cfg, writer)
    return writer.start()

def start_user_cnt_parquet_output(cfg, user_counts):
    writer = (user_counts.writeStream.outputMode(cfg["output_mode"])
            .format("parquet")
            .option("path", "./data/output/user_counts")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_users_parquet"))
    writer = apply_trigger(cfg, writer)
    return writer.start()

def start_url_cnt_parquet_output(cfg, url_counts):
    writer = (url_counts.writeStream.outputMode(cfg["output_mode"])
            .format("parquet")
            .option("path", "./data/output/url_counts")
            .option("checkpointLocation", cfg["checkpoint_location"] + "_urls_parquet"))
    writer = apply_trigger(cfg, writer)
    return writer.start()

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
        T.StructField("product_id", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("price", T.DoubleType(), True)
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

def apply_trigger(cfg, writer):
    """
    If cfg has trigger_seconds > 0, apply processing-time trigger.
    Otherwise, leave the writer unchanged (Spark default trigger).
    """
    secs = int(cfg.get("trigger_seconds", 0) or 0)
    if secs > 0:
        return writer.trigger(processingTime=f"{secs} seconds")
    return writer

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

    # FEATURE: advanced KPIs wiring
    top_urls_user  = pro_top_urls_per_user(cfg, parsed, slide_sec, window_sec)
    url_conv       = pro_url_conversion(cfg, parsed, slide_sec, window_sec)
    cat_sales      = pro_category_sales(cfg, parsed, slide_sec, window_sec)
    cart_metrics   = pro_cart_metrics(cfg, parsed, slide_sec, window_sec)
    session_fun    = pro_session_funnels(cfg, parsed)

    s_top_p  = start_top_urls_user_parquet(cfg, top_urls_user.coalesce(1))

    s_conv_p = start_url_conv_parquet(cfg, url_conv.coalesce(1))

    s_cat_p  = start_cat_sales_parquet(cfg, cat_sales.coalesce(1))

    s_cart_p = start_cart_metrics_parquet(cfg, cart_metrics.coalesce(1))
    s_sf_p   = start_session_funnels_parquet(cfg, session_fun.coalesce(1))

    # keep your existing q1/q2 streams as well

    # 1. Count events by URL and type
    url_counts = pro_url_counts_df(cfg, parsed, slide_sec, window_sec)

    # 2. Most active users
    user_counts = pro_user_count_df(cfg, parsed, slide_sec, window_sec)

    # Write outputs
    q1_parquet = start_url_cnt_parquet_output(cfg, url_counts.coalesce(1))

    q2_parquet = start_user_cnt_parquet_output(cfg, user_counts.coalesce(1))

    s_top_p.awaitTermination()
    s_conv_p.awaitTermination()
    s_cat_p.awaitTermination()
    s_cart_p.awaitTermination()
    s_sf_p.awaitTermination()
    q1_parquet.awaitTermination()
    q2_parquet.awaitTermination()


if __name__ == "__main__":
    main()
