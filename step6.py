import time
import duckdb
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("w5_2026201128")
         .master("local[*]")
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())

trips = spark.read.parquet("trips_2026201128")
clean = (trips.filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
              .withColumn("payment", F.lower(F.trim("payment")))
              .withColumn("day", F.to_date("pickup_ts")))

out_dir = "lake_trips_2026201128"
t0 = time.perf_counter()
(clean.write.mode("overwrite")
      .partitionBy("day")
      .parquet(out_dir))
print(f"Spark Parquet write vaxti: {time.perf_counter() - t0:.2f} san")

t0 = time.perf_counter()
spark.read.parquet(out_dir).groupBy("payment").agg(F.count("*").alias("n"), F.round(F.sum("fare"), 2).alias("rev")).show()
print(f"Spark read+agg vaxti: {time.perf_counter() - t0:.2f} san")

spark.stop()

con = duckdb.connect()
t0 = time.perf_counter()
res = con.execute(f"""
    SELECT payment, COUNT(*) AS n, ROUND(SUM(fare), 2) AS rev
    FROM read_parquet('{out_dir}/**/*.parquet', hive_partitioning=true)
    GROUP BY payment
    ORDER BY n DESC
""").fetchall()
print(f"DuckDB read+agg vaxti: {time.perf_counter() - t0:.2f} san")
for r in res:
    print(r)
