from pyspark.sql import SparkSession
from pyspark.sql.functions import concat_ws, date_format
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType

# Initialize Spark session
spark = SparkSession.builder \
.appName("SimpleETLPipeline") \
.getOrCreate()

# Define the schema for the input data
schema = StructType([
StructField("customer_id", IntegerType(), True),
StructField("first_name", StringType(), True),
StructField("last_name", StringType(), True),
StructField("order_date", DateType(), True),
StructField("order_total", DoubleType(), True)
])

# Read the CSV file into a DataFrame with the defined schema
df = spark.read.option("header", True).schema(schema).csv("customer_orders.csv")

# Transform the DataFrame: filter orders greater than 100, create a full name column, and select relevant columns
df_transformed = df.filter(df["order_total"] > 100) \
.withColumn("full_name", concat_ws(" ", df.first_name, df.last_name)) \
.withColumn("order_date", date_format("order_date", "dd/MM/yyyy")) \
.select("customer_id", "full_name", "order_date", "order_total") \
.fillna(0, subset=["order_total"])

# Show the transformed DataFrame
df_transformed.show()

# Write the transformed DataFrame to a Parquet file
df_transformed.write.mode("overwrite").parquet("clean_customer_data")

# Stop the Spark session
spark.stop()
