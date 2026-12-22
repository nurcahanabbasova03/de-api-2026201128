import time
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("w5_2026201128")
         .master("local[*]")
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.memory", "4g")
         .getOrCreate())

trips = spark.read.parquet("trips_2026201128")
clean = (trips.filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
              .withColumn("payment", F.lower(F.trim("payment"))))

for parts in [200, 8]:
    spark.conf.set("spark.sql.shuffle.partitions", str(parts))
    t0 = time.perf_counter()
    clean.groupBy("pickup_zone").agg(F.sum("fare").alias("rev")).count()
    print(f"shuffle.partitions={parts}: {time.perf_counter() - t0:.2f} san")

spark.conf.set("spark.sql.shuffle.partitions", "8")
t0 = time.perf_counter()
clean.groupBy("pickup_zone").agg(F.sum("fare").alias("rev")).count()
print(f"Uncached run 1: {time.perf_counter() - t0:.2f} san")

t0 = time.perf_counter()
clean.groupBy("pickup_zone").agg(F.sum("fare").alias("rev")).count()
print(f"Uncached run 2: {time.perf_counter() - t0:.2f} san")

clean.cache()
t0 = time.perf_counter()
c1 = clean.count()
print(f"Cache materialize (count={c1}): {time.perf_counter() - t0:.2f} san")

t0 = time.perf_counter()
clean.groupBy("pickup_zone").agg(F.sum("fare").alias("rev")).count()
print(f"Cached run 1: {time.perf_counter() - t0:.2f} san")

t0 = time.perf_counter()
clean.groupBy("pickup_zone").agg(F.sum("fare").alias("rev")).count()
print(f"Cached run 2: {time.perf_counter() - t0:.2f} san")

clean.unpersist()
input("Bitirmek ucun Enter")
spark.stop()
