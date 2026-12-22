from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("w5_2026201128")
         .master("local[*]")
         .config("spark.driver.host", "127.0.0.1")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.memory", "4g")
         .getOrCreate())

df = spark.read.parquet("trips_2026201128")

# 1) Problemleri say
df.select(
    F.count("*").alias("cemi"),
    F.count_if(F.col("fare") <= 0).alias("menfi_fare"),
    F.count_if(F.col("distance_km") <= 0).alias("sifir_mesafe"),
    F.count_if((F.col("fare") <= 0) | (F.col("distance_km") <= 0)).alias("silinecek")
).show()

# 2) Odenis usulunun yazilislari (evvel)
df.groupBy("payment").count().show()

# 3) Temizleme (UDF yoxdur)
clean = (df.filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
           .withColumn("payment", F.lower(F.trim("payment"))))

# 4) Netice (sonra)
clean.groupBy("payment").count().show()
print("Temiz setir sayi:", clean.count())

input("Bitirmek ucun Enter")
spark.stop()
