from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as _max, sum as _sum
import matplotlib.pyplot as plt

spark = SparkSession.builder.appName("Adim13_Akis_Grafik").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.format("delta").load("s3a://islenmis/akis_ciro_delta/")
ozet = df.groupBy("window", "magaza_id") \
    .agg(_max("islem_sayisi").alias("son_islem")) \
    .groupBy("window") \
    .agg(_sum("son_islem").alias("pencere_olay_sayisi")) \
    .orderBy("window") \
    .collect()

etiketler = [f"{r['window']['start'].strftime('%H:%M')}-{r['window']['end'].strftime('%H:%M')}" for r in ozet]
sayilar = [r["pencere_olay_sayisi"] for r in ozet]

plt.figure(figsize=(9, 4))
plt.bar(etiketler, sayilar, color="#2e86c1")
plt.xlabel("10 Dakikalık Kayan Pencere Aralığı")
plt.ylabel("Tekilleştirilmiş Olay Sayısı")
plt.title("Akış Hattı Çıktısı: 10 Dakikalık Pencerelere Göre İşlenen Olay Sayısı")
plt.xticks(rotation=20)
plt.tight_layout()
plt.savefig("kanit/grafik3_akis_pencere.png", dpi=150)
plt.close()
print("Grafik 3 (akis pencere grafigi) kaydedildi!")
spark.stop()