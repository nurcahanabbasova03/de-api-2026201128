import io, time, contextlib
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("w5_2026201128").master("local[*]")
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.memory", "4g").getOrCreate())

clean = (spark.read.parquet("trips_2026201128")
         .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
         .withColumn("payment", F.lower(F.trim("payment"))))
zones = spark.read.csv("zones_2026201128.csv", header=True, inferSchema=True)

def agg(z):
    return (clean.join(z, clean.pickup_zone == z.zone_id)
            .groupBy("district", F.to_date("pickup_ts").alias("day"))
            .agg(F.count("*").alias("trips"),
                 F.round(F.sum("fare"), 2).alias("revenue"),
                 F.round(F.avg("distance_km"), 3).alias("avg_km")))

def plan(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain("formatted")
    return buf.getvalue()

def measure(df, name):
    spark.sparkContext.setJobDescription(name)
    times = []
    for _ in range(3):
        t = time.time()
        df.write.format("noop").mode("overwrite").save()
        times.append(time.time() - t)
    joins = sorted({w for w in ("BroadcastHashJoin", "SortMergeJoin") if w in plan(df)})
    print(f"{name}: {joins}, median {sorted(times)[1]:.2f} san")

result = agg(F.broadcast(zones))
result.orderBy("district", "day").show(10)

# Spark SQL
clean.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")
sql = spark.sql("""
SELECT /*+ BROADCAST(z) */ z.district, to_date(t.pickup_ts) AS day,
       count(*) AS trips, round(sum(t.fare), 2) AS revenue,
       round(avg(t.distance_km), 3) AS avg_km
FROM trips t JOIN zones z ON t.pickup_zone = z.zone_id
GROUP BY z.district, to_date(t.pickup_ts)
""")
print("Netice setirleri:", result.count(), "| SQL:", sql.count())
print("Cemi gedis:", result.agg(F.sum("trips")).first()[0])

result.count()  # isinme
measure(result, "broadcast")
full = plan(result)

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
no_bc = agg(zones)
measure(no_bc, "broadcastsiz")
full += plan(no_bc)

open("plans_step3.txt", "w", encoding="utf-8").write(full)
input("Bitirmek ucun Enter")
spark.stop()
