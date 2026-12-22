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

# 1) Ən "isti" (skewed) zonanı tap
top_zones = clean.groupBy("pickup_zone").count().orderBy(F.desc("count"))
top_zones.show(10)
total = clean.count()
hot_row = top_zones.first()
print(f"Isti zona: {hot_row['pickup_zone']} | {hot_row['count']} setir ({hot_row['count']/total*100:.1f}%)")

# 2) Adi groupBy (salting-siz)
t0 = time.perf_counter()
res_plain = clean.groupBy("pickup_zone").agg(F.sum("fare").alias("total_fare"))
res_plain.count()
t_plain = time.perf_counter() - t0
print(f"Adi groupBy vaxti: {t_plain:.2f} san")

# 3) Salting ilə 2 mərhələli groupBy (N = 16)
N = 16
t0 = time.perf_counter()
salted = clean.withColumn("salt", (F.rand(seed=42) * N).cast("int"))
stage1 = salted.groupBy("pickup_zone", "salt").agg(F.sum("fare").alias("part_fare"))
res_salted = stage1.groupBy("pickup_zone").agg(F.sum("part_fare").alias("total_fare"))
res_salted.count()
t_salted = time.perf_counter() - t0
print(f"Salting (N={N}) vaxti: {t_salted:.2f} san")

input("Bitirmek ucun Enter")
spark.stop()
