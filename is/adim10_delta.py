from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum

spark = SparkSession.builder \
    .appName("Adim10_Delta_G221210044") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

delta_yol = "s3a://tablolar/satis_delta/"
temiz_df = spark.read.parquet("s3a://islenmis/satis_zstd/").cache()

# 1. SÜRÜM 0: İlk 13 günü (2026-11-04 .. 2026-11-16) Delta tablosu olarak yaz
print("\n[1/4] Sürüm 0 yazılıyor (ilk 13 gün)...")
temiz_df.filter(col("tarih") < "2026-11-17") \
    .coalesce(4) \
    .write.format("delta").mode("overwrite").save(delta_yol)

# 2. SÜRÜM 1: 14. günü (2026-11-17) ikinci yazma olarak ekle (append)
print("[2/4] Sürüm 1 yazılıyor (yeni gün ekleme: 2026-11-17)...")
temiz_df.filter(col("tarih") == "2026-11-17") \
    .coalesce(1) \
    .write.format("delta").mode("append").save(delta_yol)

# 3. DESCRIBE HISTORY İLE SÜRÜM GEÇMİŞİNİ GÖSTER
print("\n=== 3. DELTA TABLO GEÇMİŞİ (DESCRIBE HISTORY) ===")
spark.sql(f"DESCRIBE HISTORY delta.`{delta_yol}`") \
    .select("version", "timestamp", "operation", "operationMetrics") \
    .show(truncate=False)

# 4. ZAMAN YOLCULUĞU (versionAsOf=0 vs Güncel Sürüm 1)
print("=== 4. ZAMAN YOLCULUĞU KARŞILAŞTIRMASI ===")
v0_df = spark.read.format("delta").option("versionAsOf", 0).load(delta_yol)
v1_df = spark.read.format("delta").load(delta_yol)

v0_sayisi = v0_df.count()
v1_sayisi = v1_df.count()
v0_ciro = v0_df.filter(col("tur") == "satis").agg(_sum(col("adet") * col("birim_fiyat"))).first()[0]
v1_ciro = v1_df.filter(col("tur") == "satis").agg(_sum(col("adet") * col("birim_fiyat"))).first()[0]

print(f"Sürüm 0 (versionAsOf=0) -> Satır: {v0_sayisi:,} | Ciro: {v0_ciro:,.2f} TL")
print(f"Sürüm 1 (Güncel)        -> Satır: {v1_sayisi:,} | Ciro: {v1_ciro:,.2f} TL")
print(f"Eklenen 14. Gün Farkı   -> Satır: +{v1_sayisi - v0_sayisi:,} | Ciro: +{v1_ciro - v0_ciro:,.2f} TL")

spark.stop()