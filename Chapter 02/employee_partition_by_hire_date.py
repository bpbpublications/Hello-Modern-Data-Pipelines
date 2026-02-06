from pyspark.sql import SparkSession
from pyspark.sql.functions import year, month

# Step 1: Initialize Spark Session
spark = SparkSession.builder \
    .appName("Employee Data Partitioning") \
    .master("local[*]") \
    .getOrCreate()

# Step 2: Read the CSV file
input_path = "input_data/employee_data.csv"  # adjust the path if needed

employee_df = spark.read.option("header", "true") \
    .option("inferSchema", "true") \
    .csv(input_path)

# Step 3: Add year and month columns for partitioning (optional but cleaner)
employee_df_with_date = employee_df.withColumn("hire_year", year("hire_date")) \
                                   .withColumn("hire_month", month("hire_date"))

# Step 4: Write the data partitioned by hire_year and hire_month
output_path = "output_data/employee_partitioned"

employee_df_with_date.write \
    .partitionBy("hire_year", "hire_month") \
    .mode("overwrite") \
    .parquet(output_path)

# Step 5: Stop the Spark session
spark.stop()