import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum

mod = sys.argv[1]
spark = SparkSession.builder.appName(f"Adim10_Atomik_{mod}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

delta_yol = "s3a://tablolar/satis_delta/"
parquet_yol = "s3a://islenmis/satis_deney_parquet/"

def s3_dosya_listele(path):
    sc = spark.sparkContext
    conf = sc._jsc.hadoopConfiguration()
    uri = sc._jvm.java.net.URI(path)
    fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    p = sc._jvm.org.apache.hadoop.fs.Path(path)
    if not fs.exists(p):
        print("Klasör S3'te bulunamadı!")
        return
    it = fs.listFiles(p, True)
    dosyalar = []
    while it.hasNext():
        f = it.next()
        dosyalar.append((f.getPath().getName(), f.getLen()))
    print(f"Toplam dosya sayısı: {len(dosyalar)}")
    for ad, boyut in dosyalar[:15]:
        print(f"  - {ad} ({boyut:,} bayt)")

if mod == "delta_yaz":
    ham_df = spark.read.json("s3a://ham/satis/").repartition(8)
    print("\n>>> DELTA YAZMA BASLADI (3.000.000 SATIR)! 3-4 SANIYE SONRA CTRL+C YAPIN <<<\n")
    ham_df.write.format("delta").mode("overwrite").save(delta_yol)

elif mod == "delta_kontrol":
    print("\n=== DELTA TABLOSU KESINTI SONRASI KONTROL ===")
    df = spark.read.format("delta").load(delta_yol)
    print(f"Durum: SAĞLAM! Okunan satır sayısı: {df.count():,}")
    spark.sql(f"DESCRIBE HISTORY delta.`{delta_yol}`") \
        .select("version", "operation").show(truncate=False)

elif mod == "parquet_hazirla":
    temiz_df = spark.read.parquet("s3a://islenmis/satis_zstd/").coalesce(4)
    temiz_df.write.mode("overwrite").parquet(parquet_yol)
    print("\nÇıplak Parquet başlangıç tablosu hazırlandı (2,992,947 satır).")

elif mod == "parquet_yaz":
    ham_df = spark.read.json("s3a://ham/satis/").repartition(8)
    print("\n>>> CIPLAK PARQUET OVERWRITE BASLADI! 3-4 SANIYE SONRA CTRL+C YAPIN <<<\n")
    ham_df.write.mode("overwrite").parquet(parquet_yol)

elif mod == "parquet_kontrol":
    print("\n=== CIPLAK PARQUET KESINTI SONRASI KONTROL ===")
    s3_dosya_listele(parquet_yol)
    try:
        df = spark.read.parquet(parquet_yol)
        print(f"Okunabilen satır sayısı: {df.count():,} (Beklenen: 2,992,947)")
    except Exception as e:
        print(f"HATA / BOZUK DOSYA TESPIT EDILDI:\n{str(e)[:400]}")

spark.stop()