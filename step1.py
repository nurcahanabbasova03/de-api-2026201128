from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("w5_2026201128")
         .master("local[*]").config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.memory", "4g")
         .getOrCreate())

df = spark.read.parquet("trips_2026201128")

print("Setir sayi:", df.count())
print("Partition sayi:", df.rdd.getNumPartitions())
print("Nuve sayi (Spark):", spark.sparkContext.defaultParallelism)
df.printSchema()

input("Spark UI: http://localhost:4040  (bitirmek ucun Enter)")
spark.stop()
