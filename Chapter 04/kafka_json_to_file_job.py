import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

def load_config(path):
    with open(path, 'r') as f:
        return yaml.safe_load(f)

def run_ingestion_job(config_path: str):
    config = load_config(config_path)
    source_conf = config['data_sources'][0]

    spark = SparkSession.builder \
        .appName("KafkaJsonToFile") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()

    kafka_options = {
        "kafka.bootstrap.servers": source_conf['kafka_config']['bootstrap_servers'],
        "subscribe": source_conf['kafka_config']['topic'],
        "startingOffsets": source_conf['kafka_config'].get('starting_offsets', 'earliest')
    }

    json_schema_str = source_conf.get("json_schema")
    if not json_schema_str:
        raise ValueError("Missing 'json_schema' in config")

    df_raw = spark.read \
        .format("kafka") \
        .options(**kafka_options) \
        .load()

    df_json = df_raw.selectExpr("CAST(value AS STRING) as json_str")

    df_parsed = df_json.select(
        from_json(col("json_str"), json_schema_str).alias("data")
    ).select("data.*")

    df_parsed.write.mode("overwrite").json("output_json/user_events")

    spark.stop()

if __name__ == "__main__":
    run_ingestion_job("./config/input_config.yml")