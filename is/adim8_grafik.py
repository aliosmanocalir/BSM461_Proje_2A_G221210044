import csv
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, sum as _sum, when, broadcast

spark = SparkSession.builder.appName("Adim8_Grafik_Veri").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
os.makedirs("kanit", exist_ok=True)

satis_df = spark.read.parquet("s3a://islenmis/satis_zstd/")
magazalar_df = spark.read.option("header", "true").option("inferSchema", "true").csv("s3a://ham/boyut/satis/magazalar.csv")
urunler_df = spark.read.option("header", "true").option("inferSchema", "true").csv("s3a://ham/boyut/satis/urunler.csv")

s3 = satis_df.withColumn("saat", hour("olay_zamani")) \
    .groupBy("magaza_id", "saat") \
    .agg(
        _sum(when(col("tur") == "satis", col("adet")).otherwise(0)).alias("toplam_satis"),
        _sum(when(col("tur") == "iade", col("adet")).otherwise(0)).alias("toplam_iade")
    ) \
    .filter(col("toplam_satis") > 0) \
    .withColumn("iade_orani", (col("toplam_iade") / col("toplam_satis")) * 100) \
    .join(broadcast(magazalar_df), "magaza_id") \
    .select("magaza_id", "sehir", "saat", "toplam_satis", "toplam_iade", "iade_orani") \
    .orderBy(col("iade_orani").desc()).limit(10).collect()

s4 = satis_df.filter(col("tur") == "satis") \
    .withColumn("gelir", col("adet") * col("birim_fiyat")) \
    .groupBy("urun_id").agg(_sum("gelir").alias("toplam_gelir")) \
    .join(broadcast(urunler_df), "urun_id") \
    .select("urun_id", "kategori", "marka", "toplam_gelir") \
    .orderBy(col("toplam_gelir").desc()).limit(10).collect()

with open("kanit/soru3_sonuc.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["magaza_id", "sehir", "saat", "toplam_satis", "toplam_iade", "iade_orani"])
    for r in s3:
        w.writerow([r["magaza_id"], r["sehir"], r["saat"], r["toplam_satis"], r["toplam_iade"], round(r["iade_orani"], 2)])

with open("kanit/soru4_sonuc.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["urun_id", "kategori", "marka", "toplam_gelir"])
    for r in s4:
        w.writerow([r["urun_id"], r["kategori"], r["marka"], round(r["toplam_gelir"], 2)])

print("CSV dosyalari basariyla kaydedildi!")
spark.stop()