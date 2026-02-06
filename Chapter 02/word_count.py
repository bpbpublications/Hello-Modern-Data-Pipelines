from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col

# Initialize SparkSession
spark = SparkSession.builder \
    .appName("WordCountExample") \
    .master("local[*]") \
    .getOrCreate()

# Read text file
input_path = "input_data/sample_text.txt"
lines = spark.read.text(input_path)

# Split lines into words
words = lines.select(explode(split(col("value"), "\\s+")).alias("word"))

# Count word frequencies
word_counts = words.groupBy("word").count()

# Write results to CSV
output_path = "output_data/word_counts"
word_counts.write.mode("overwrite").csv(output_path, header=True)

# Stop SparkSession
spark.stop()
