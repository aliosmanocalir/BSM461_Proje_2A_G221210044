from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum

spark = SparkSession.builder \
    .appName("Adim11_Kontrol_G221210044") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

ciro_delta = spark.read.format("delta").load("s3a://islenmis/akis_ciro_delta/")
stok_delta = spark.read.format("delta").load("s3a://islenmis/akis_stok_delta/")

# Not: 10 dk pencere / 5 dk kayma adımı olduğu için her olay 2 komşu pencerede yer alır.
# Güncel pencere durumlarının (en son commit edilen mikro-yığınların) özeti:
print("\n=== S3 DELTA AKIŞ ÇIKTI ÖZETİ ===")
print(f"Ciro Delta toplam satır (pencere güncelleme kaydı): {ciro_delta.count()}")
print(f"Stok Delta toplam satır (pencere güncelleme kaydı): {stok_delta.count()}")

print("\n=== DELTA İŞLEM GEÇMİŞİ (CHECKPOINT & IDEMPOTENT COMMIT KANITI) ===")
spark.sql("DESCRIBE HISTORY delta.`s3a://islenmis/akis_ciro_delta/`") \
    .select("version", "timestamp", "operation", "operationParameters") \
    .show(10, truncate=False)

print("=== ÖRNEK AKIŞ ÇIKTISI (S3 DELTA - MAĞAZA CİRO) ===")
ciro_delta.orderBy("window", "magaza_id").show(10, truncate=False)

spark.stop()