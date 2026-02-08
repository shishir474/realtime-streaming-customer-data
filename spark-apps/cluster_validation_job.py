from pyspark.sql import SparkSession

# Initialize Spark Session
spark = SparkSession.builder.appName("ClusterValidation").getOrCreate()

sc = spark.sparkContext

print("--- Starting Spark Cluster Validation ---")

# 1. Create a simple list and parallelize it
data = range(1, 10001)
dist_data = sc.parallelize(data, 10) # Splits data into 10 partitions across workers

# 2. Perform a simple transformation and action
# This forces the worker to do the math
sum_result = dist_data.map(lambda x: x * 2).sum()

print(f"--- Calculation Result: {sum_result} ---")

# 3. Check Worker Info
# This will list how many executors/workers are active
num_executors = sc.statusTracker().getExecutorInfos()
print(f"--- Connected Executors: {len(num_executors)} ---")

print("--- Validation Successful! ---")

spark.stop()