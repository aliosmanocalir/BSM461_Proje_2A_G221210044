from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, max as _max

spark = SparkSession.builder \
    .appName("Adim10_Delta_G221210044") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

delta_yol = "s3a://tablolar/satis_delta/"
temiz_df = spark.read.parquet("s3a://islenmis/satis_zstd/").cache()

# Verideki son günü (14. gün) dinamik olarak bul
son_gun = temiz_df.agg(_max("tarih")).first()[0]

# 1. SÜRÜM 0 (veya yeni overwrite sürümü): İlk 13 günü Delta tablosu olarak yaz
print(f"\n[1/4] İlk 13 gün yazılıyor ({son_gun} öncesi)...")
temiz_df.filter(col("tarih") < son_gun) \
    .coalesce(4) \
    .write.format("delta").mode("overwrite").save(delta_yol)

# 2. SÜRÜM 1 (veya yeni append sürümü): 14. günü ikinci yazma olarak ekle
print(f"[2/4] 14. gün ekleniyor (append: {son_gun})...")
temiz_df.filter(col("tarih") == son_gun) \
    .coalesce(1) \
    .write.format("delta").mode("append").save(delta_yol)

# 3. DESCRIBE HISTORY İLE SÜRÜM GEÇMİŞİNİ GÖSTER
print("\n=== 3. DELTA TABLO GEÇMİŞİ (DESCRIBE HISTORY) ===")
gecmis_df = spark.sql(f"DESCRIBE HISTORY delta.`{delta_yol}`") \
    .select("version", "timestamp", "operation", "operationMetrics") \
    .orderBy(col("version").desc())
gecmis_df.show(truncate=False)

# 4. ZAMAN YOLCULUĞU (Son yazmadan önceki sürüm vs güncel sürüm)
print("=== 4. ZAMAN YOLCULUĞU KARŞILAŞTIRMASI ===")
surumler = [r["version"] for r in gecmis_df.select("version").limit(2).collect()]
son_surum = surumler[0]
onceki_surum = surumler[1] if len(surumler) > 1 else 0

v0_df = spark.read.format("delta").option("versionAsOf", onceki_surum).load(delta_yol)
v1_df = spark.read.format("delta").option("versionAsOf", son_surum).load(delta_yol)

v0_sayisi = v0_df.count()
v1_sayisi = v1_df.count()
v0_ciro = v0_df.filter(col("tur") == "satis").agg(_sum(col("adet") * col("birim_fiyat"))).first()[0] or 0.0
v1_ciro = v1_df.filter(col("tur") == "satis").agg(_sum(col("adet") * col("birim_fiyat"))).first()[0] or 0.0

print(f"Önceki Sürüm (versionAsOf={onceki_surum}) -> Satır: {v0_sayisi:,} | Ciro: {v0_ciro:,.2f} TL")
print(f"Güncel Sürüm (versionAsOf={son_surum}) -> Satır: {v1_sayisi:,} | Ciro: {v1_ciro:,.2f} TL")
print(f"Eklenen 14. Gün Farkı          -> Satır: +{v1_sayisi - v0_sayisi:,} | Ciro: +{v1_ciro - v0_ciro:,.2f} TL")

spark.stop()