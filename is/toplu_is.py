import os
import csv
import time
import io
import contextlib
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, sum as _sum, when, broadcast

spark = SparkSession.builder \
    .appName("Adim8_Toplu_Is_G221210044") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

os.makedirs("kanit", exist_ok=True)

# 1. VERİLERİ OKU (Parquet + Boyut Tabloları)
satis_df = spark.read.parquet("s3a://islenmis/satis_zstd/")
magazalar_df = spark.read.option("header", "true").option("inferSchema", "true") \
    .csv("s3a://ham/boyut/satis/magazalar.csv")
urunler_df = spark.read.option("header", "true").option("inferSchema", "true") \
    .csv("s3a://ham/boyut/satis/urunler.csv")

# --- SORU 3: Saatlik Dilimlere Göre Mağaza İade Oranları ---
def soru3_sorgusu(use_broadcast=True):
    m_df = broadcast(magazalar_df) if use_broadcast else magazalar_df
    return satis_df \
        .withColumn("saat", hour("olay_zamani")) \
        .groupBy("magaza_id", "saat") \
        .agg(
            _sum(when(col("tur") == "satis", col("adet")).otherwise(0)).alias("toplam_satis"),
            _sum(when(col("tur") == "iade", col("adet")).otherwise(0)).alias("toplam_iade")
        ) \
        .filter(col("toplam_satis") > 0) \
        .withColumn("iade_orani", (col("toplam_iade") / col("toplam_satis")) * 100) \
        .join(m_df, "magaza_id") \
        .select("magaza_id", "sehir", "saat", "toplam_satis", "toplam_iade", "iade_orani") \
        .orderBy(col("iade_orani").desc()) \
        .limit(10)

# --- SORU 4: En Çok Gelir Getiren İlk 10 Ürün ---
def soru4_sorgusu(use_broadcast=True):
    u_df = broadcast(urunler_df) if use_broadcast else urunler_df
    return satis_df \
        .filter(col("tur") == "satis") \
        .withColumn("gelir", col("adet") * col("birim_fiyat")) \
        .groupBy("urun_id") \
        .agg(_sum("gelir").alias("toplam_gelir")) \
        .join(u_df, "urun_id") \
        .select("urun_id", "kategori", "marka", "toplam_gelir") \
        .orderBy(col("toplam_gelir").desc()) \
        .limit(10)

def kaydet_csv(df, dosya_yolu):
    satirlar = df.collect()
    with open(dosya_yolu, "w", newline="", encoding="utf-8") as f:
        yazici = csv.writer(f)
        yazici.writerow(df.columns)
        for s in satirlar:
            yazici.writerow(list(s))

# 2. EXPLAIN PLANINI kanit/explain-1.txt DOSYASINA KAYDET
print("\n[1/4] Explain planı kanit/explain-1.txt dosyasına yazılıyor...")
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    print("=== SORU 4 (En Çok Gelir Getiren Ürünler) FİZİKSEL PLANI ===")
    soru4_sorgusu(use_broadcast=True).explain(mode="formatted")
with open("kanit/explain-1.txt", "w", encoding="utf-8") as f:
    f.write(buf.getvalue())

# 3. PERFORMANS KARARI ÖLÇÜMÜ (ÖNCE vs SONRA - 3'ER TEKRAR)
print("\n[2/4] Performans testi başlıyor (3'er tekrar)...")

# ÖNCE: Varsayılan ayar (shuffle.partitions=200, autoBroadcast kapalı -> SortMergeJoin)
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
once_sureler = []
for i in range(3):
    t0 = time.time()
    soru3_sorgusu(use_broadcast=False).collect()
    soru4_sorgusu(use_broadcast=False).collect()
    once_sureler.append(round(time.time() - t0, 3))

# SONRA: İyileştirilmiş ayar (shuffle.partitions=8 + BroadcastHashJoin)
spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
sonra_sureler = []
for i in range(3):
    t0 = time.time()
    res3 = soru3_sorgusu(use_broadcast=True).collect()
    res4 = soru4_sorgusu(use_broadcast=True).collect()
    sonra_sureler.append(round(time.time() - t0, 3))

ort_once = round(sum(once_sureler) / 3, 3)
ort_sonra = round(sum(sonra_sureler) / 3, 3)
hizlanma = round(ort_once / ort_sonra, 2)

print("\n=== PERFORMANS ÖLÇÜMÜ SONUÇLARI ===")
print(f"ÖNCE  (shuffle=200, SortMergeJoin) : {once_sureler} | Ortalama: {ort_once} sn")
print(f"SONRA (shuffle=8,   BroadcastJoin) : {sonra_sureler} | Ortalama: {ort_sonra} sn")
print(f"Hızlanma Oranı                     : {hizlanma}x")

# 4. GRAFİKLER İÇİN KÜÇÜLTÜLMÜŞ SONUÇLARI CSV OLARAK KAYDET
print("\n[3/4] Grafik verileri kanit/ klasörüne kaydediliyor...")
kaydet_csv(soru3_sorgusu(use_broadcast=True), "kanit/soru3_sonuc.csv")
kaydet_csv(soru4_sorgusu(use_broadcast=True), "kanit/soru4_sonuc.csv")

print("\n--- SORU 3 (İlk 10) ---")
soru3_sorgusu(use_broadcast=True).show(truncate=False)
print("\n--- SORU 4 (İlk 10) ---")
soru4_sorgusu(use_broadcast=True).show(truncate=False)

# 5. SPARK UI EKRAN GÖRÜNTÜSÜ İÇİN BEKLEME
print("\n[4/4] Spark UI açık! Tarayıcıdan http://localhost:4040 adresine girip")
print("      'Stages' ekran görüntüsünü al (kanit/spark_ui.png). 45 saniye bekleniyor...")
time.sleep(45)

spark.stop()