import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, date_format, quarter, count, sum

# --------------------
# Logger Configuration
# --------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("DataProcessingJob")

# --------------------
# Spark Session Setup
# --------------------
logger.info("Starting Spark session...")
spark = SparkSession.builder \
    .appName("DataProcessingJob") \
    .master("local[*]") \
    .config("spark.jars.packages", "io.delta:delta-core_2.12:1.2.1") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# --------------------
# Load Raw Data
# --------------------
logger.info("Reading raw purchase data...")
purchases = spark.read.json("data/raw/purchases.json")

# --------------------
# Cleansing
# --------------------
logger.info("Applying cleansing steps...")
purchases_clean = purchases \
    .filter("purchase_amount IS NOT NULL AND product_id IS NOT NULL AND customer_id IS NOT NULL") \
    .withColumn("timestamp", to_timestamp("timestamp")) \
    .withColumn("purchase_amount", col("purchase_amount").cast("double"))

# --------------------
# Enrichment
# --------------------
logger.info("Reading product and customer reference data...")
products = spark.read.json("data/raw/products.json")
customers = spark.read.json("data/raw/customers.json")

logger.info("Joining enrichment data...")
enriched = purchases_clean \
    .join(products, on="product_id", how="left") \
    .join(customers, on="customer_id", how="left")

# --------------------
# Feature Derivation
# --------------------
logger.info("Deriving new fields...")
enriched = enriched \
    .withColumn("day_of_week", date_format("timestamp", "E")) \
    .withColumn("discount_applied", col("price") - col("purchase_amount"))

# --------------------
# Aggregation
# --------------------
logger.info("Aggregating data by customer and quarter...")
aggregated = enriched \
    .groupBy("customer_id", quarter("timestamp").alias("quarter")) \
    .agg(
        sum("purchase_amount").alias("total_spend"),
        count("*").alias("transaction_count")
    )

# --------------------
# Write Output
# --------------------
output_path = "data/curated/customer_spend"
logger.info("Writing aggregated data to %s...", output_path)
aggregated.write.format("delta").mode("overwrite").save("data/curated/customer_spend")

logger.info("Data processing job completed successfully.")