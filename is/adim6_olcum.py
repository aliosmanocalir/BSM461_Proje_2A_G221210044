import time
import csv
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, to_date

spark = SparkSession.builder \
    .appName("Adim6_Olcum_G221210044") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def s3_boyut_ve_dosya_say(path):
    sc = spark.sparkContext
    hadoop_conf = sc._jsc.hadoopConfiguration()
    uri = sc._jvm.java.net.URI(path)
    fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    it = fs.listFiles(sc._jvm.org.apache.hadoop.fs.Path(path), True)
    toplam_bayt = 0
    dosya_sayisi = 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().getName()
        if not ad.startswith("_") and not ad.startswith("."):
            toplam_bayt += f.getLen()
            dosya_sayisi += 1
    return toplam_bayt / (1024 * 1024), dosya_sayisi  # MB, adet

def sorgu_suresi_olc(df):
    t0 = time.time()
    df.filter(col("tur") == "satis") \
      .groupBy("magaza_id") \
      .agg(_sum(col("adet") * col("birim_fiyat")).alias("ciro")) \
      .collect()
    return round(time.time() - t0, 3)

olcumler = []

# 1. HAM JSON OKUMA VE BOYUT
json_yol = "s3a://ham/satis/"
json_mb, json_dosya = s3_boyut_ve_dosya_say(json_yol)
ham_df = spark.read.json(json_yol)

json_sure = sorgu_suresi_olc(ham_df)
olcumler.append(["bicim_json", f"{json_mb:.2f} MB", f"{json_sure} sn", f"{json_dosya} dosya"])

# 2. KİRLİ VERİ SAYIMI (Z10)
toplam_satir = ham_df.count()
tekil_satir = ham_df.dropDuplicates(["siparis_id", "tur"]).count()
tekrar_sayisi = toplam_satir - tekil_satir
bos_magaza = ham_df.filter(col("magaza_id").isNull()).count()
bos_urun = ham_df.filter(col("urun_id").isNull()).count()
bos_fiyat = ham_df.filter(col("birim_fiyat").isNull()).count()

olcumler.append(["z10_toplam_satir", toplam_satir, "-", "-"])
olcumler.append(["z10_tekrar_eden", tekrar_sayisi, "-", "-"])
olcumler.append(["z10_bos_magaza_id", bos_magaza, "-", "-"])
olcumler.append(["z10_bos_urun_id", bos_urun, "-", "-"])
olcumler.append(["z10_bos_birim_fiyat", bos_fiyat, "-", "-"])

# Temizlenmiş ve tarih sütunu eklenmiş DataFrame
temiz_df = ham_df \
    .dropDuplicates(["siparis_id", "tur"]) \
    .filter(col("magaza_id").isNotNull() & col("urun_id").isNotNull()) \
    .withColumn("tarih", to_date("olay_zamani"))

# 3. ÜÇ KODEKLE PARQUET YAZMA, BOYUT, DOSYA SAYISI VE OKUMA SÜRESİ
for kodek in ["snappy", "zstd", "gzip"]:
    hedef = f"s3a://islenmis/satis_{kodek}/"
    # Küçük dosya oluşmaması için partitionBy("tarih") öncesi coalesce(1)
    temiz_df.coalesce(1).write \
        .mode("overwrite") \
        .option("compression", kodek) \
        .partitionBy("tarih") \
        .parquet(hedef)

    pq_mb, pq_dosya = s3_boyut_ve_dosya_say(hedef)
    pq_df = spark.read.parquet(hedef)
    pq_sure = sorgu_suresi_olc(pq_df)
    olcumler.append([f"parquet_{kodek}", f"{pq_mb:.2f} MB", f"{pq_sure} sn", f"{pq_dosya} dosya"])

# 4. SONUÇLARI EKRANA BAS VE kanit/olcumler.csv DOSYASINA YAZ
os.makedirs("kanit", exist_ok=True)
csv_yolu = "kanit/olcumler.csv"
with open(csv_yolu, "w", newline="", encoding="utf-8") as f:
    yazici = csv.writer(f)
    yazici.writerow(["metrik", "boyut_veya_deger", "sorgu_suresi", "dosya_sayisi"])
    yazici.writerows(olcumler)

print("\n=== ADIM 6 ÖLÇÜM SONUÇLARI (kanit/olcumler.csv'ye yazıldı) ===")
for satir in olcumler:
    print(satir)

spark.stop()