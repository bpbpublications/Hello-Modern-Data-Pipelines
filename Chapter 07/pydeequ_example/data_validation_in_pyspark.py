import os

from pydeequ.checks import *
from pydeequ.verification import *
from pydeequ.verification import VerificationResult
from pyspark.sql import SparkSession

# Initialize Spark session with Deequ package
spark = (SparkSession.builder
         .appName("PyDeequValidation")
         .config("spark.jars.packages", "com.amazon.deequ:deequ:1.2.2-spark-3.0")
         .master("local[*]")
         .getOrCreate())

# Load sample dataset
data = spark.read.option("header", "true").csv("./data/raw/user_data.csv")

# Define data quality checks
check = Check(spark, CheckLevel.Error, "User Data Quality") \
    .hasSize(lambda x: x > 0) \
    .isComplete("user_id") \
    .isUnique("user_id") \
    .isComplete("email") \
    .isContainedIn("country", ["US", "IN", "UK"])

# Run verification suite
verification_result = VerificationSuite(spark) \
    .onData(data) \
    .addCheck(check) \
    .run()

# Convert check results to DataFrame
result_df = VerificationResult.checkResultsAsDataFrame(spark, verification_result)
result_df.show()

# Write validation metrics to a JSON path for dashboarding or alerting
result_df.repartition(1).write.mode("overwrite").json("./data/output/data_quality")

# Gracefully shut down Spark to release resources
spark.stop()

# Forcefully terminate the JVM (Deequ uses JVM under the hood)
os._exit(0)