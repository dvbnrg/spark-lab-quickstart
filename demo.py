import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count

spark = (
	SparkSession.builder.appName("CoreFeaturesLab")
	.master("spark://spark-master:7077")
	.getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. RDDs
print("\n--- 1. RDD Word Count ---")
lines = spark.sparkContext.parallelize(
	["spark is fast", "spark is distributed", "docker makes it easy"]
)
counts = (
	lines.flatMap(lambda line: line.split(" "))
	.map(lambda word: (word, 1))
	.reduceByKey(lambda a, b: a + b)
)
print(counts.collect())

# 2. DataFrames
print("\n--- 2. DataFrame API ---")
data = [
	("Alice", "Eng", 140),
	("Bob", "Eng", 160),
	("Carol", "Ops", 130),
	("Dan", "Ops", 120),
]
df = spark.createDataFrame(data, ["name", "dept", "salary_k"])
df.groupBy("dept").agg(
	avg("salary_k").alias("avg_salary"), count("*").alias("headcount")
).show()

# 3. Spark SQL
print("\n--- 3. Spark SQL ---")
df.createOrReplaceTempView("employees")
spark.sql(
	"SELECT name, salary_k FROM employees WHERE salary_k > 135 ORDER BY salary_k DESC"
).show()

# 4. Structured Streaming
print("\n--- 4. Structured Streaming ---")
stream_df = (
	spark.readStream.format("rate")
	.option("rowsPerSecond", 2)
	.option("numPartitions", 2)
	.load()
)
agg_stream = (
	stream_df.select((col("value") % 2).alias("bucket"))
	.groupBy("bucket")
	.count()
)

query = (
	agg_stream.writeStream.outputMode("complete")
	.format("console")
	.option("truncate", "false")
	.option("checkpointLocation", "/tmp/spark/checkpoints/bucket_counts")
	.start()
)

time.sleep(6)
query.stop()
query.awaitTermination()

spark.stop()