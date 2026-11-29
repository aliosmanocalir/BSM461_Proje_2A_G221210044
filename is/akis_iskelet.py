import argparse
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, when, sum as _sum, count
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType

parser = argparse.ArgumentParser()
parser.add_argument("--sablon", default="satis")
parser.add_argument("--konu", default="satislar")
parser.add_argument("--watermark", default="10 minutes")
parser.add_argument("--cikti", default="console", choices=["console", "s3"])
args = parser.parse_args()

spark = SparkSession.builder \
    .appName("Satis_Akis_G221210044") \
    .config("spark.sql.shuffle.partitions", "6") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

sema = StructType([
    StructField("olay_zamani", TimestampType(), True),
    StructField("siparis_id", StringType(), True),
    StructField("magaza_id", IntegerType(), True),
    StructField("urun_id", IntegerType(), True),
    StructField("adet", IntegerType(), True),
    StructField("birim_fiyat", FloatType(), True),
    StructField("tur", StringType(), True)
])

# 1. Kafka'dan oku
ham_akis = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", args.konu) \
    .option("startingOffsets", "earliest") \
    .load()

# 2. JSON ayrıştır + Watermark + Tekilleştirme (Exactly-Once için mükerrer kayıt ayıklama)
temiz_akis = ham_akis.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), sema).alias("v")) \
    .select("v.*") \
    .filter(col("olay_zamani").isNotNull() & col("siparis_id").isNotNull()) \
    .withWatermark("olay_zamani", args.watermark) \
    .dropDuplicates(["olay_zamani", "siparis_id", "tur"])

# 3. SORU 1: 10 dk kayan pencerelerde (5 dk adım) mağaza bazlı net ciro ve işlem adedi
soru1_df = temiz_akis \
    .withColumn("net_tutar",
                when(col("tur") == "satis", col("adet") * col("birim_fiyat"))
                .when(col("tur") == "iade", -col("adet") * col("birim_fiyat"))
                .otherwise(0.0)) \
    .groupBy(window(col("olay_zamani"), "10 minutes", "5 minutes"), col("magaza_id")) \
    .agg(
        _sum("net_tutar").alias("toplam_net_ciro"),
        count("siparis_id").alias("islem_sayisi")
    )

# 4. SORU 2: 10 dk kayan pencerelerde (5 dk adım) ürün bazlı net stok değişimi
soru2_df = temiz_akis \
    .withColumn("stok_etkisi",
                when(col("tur") == "satis", -col("adet"))
                .when(col("tur") == "iade", col("adet"))
                .otherwise(0)) \
    .groupBy(window(col("olay_zamani"), "10 minutes", "5 minutes"), col("urun_id")) \
    .agg(
        _sum(when(col("tur") == "satis", col("adet")).otherwise(0)).alias("satilan_adet"),
        _sum(when(col("tur") == "iade", col("adet")).otherwise(0)).alias("iade_adet"),
        _sum("stok_etkisi").alias("net_stok_degisimi")
    )

if args.cikti == "console":
    q1 = soru1_df.writeStream \
        .queryName("Soru1_Magaza_Ciro") \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    q2 = soru2_df.writeStream \
        .queryName("Soru2_Urun_Stok") \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    toplam_kafka_giren = 0
    toplam_wm_elenen = 0
    try:
        while q1.isActive and q2.isActive:
            time.sleep(5)
            p = q1.lastProgress
            if p and p.get("numInputRows", 0) > 0:
                giren = p["numInputRows"]
                state_ops = p.get("stateOperators", [])
                elenen = sum(op.get("numRowsDroppedByWatermark", 0) for op in state_ops)
                toplam_kafka_giren += giren
                toplam_wm_elenen += elenen
                print(f"[METRIK] Batch Kafka Giren: {giren} | Watermark Elenen: {elenen} | Kümülatif Kafka Giren: {toplam_kafka_giren} | Kümülatif Watermark Elenen: {toplam_wm_elenen}")
    except KeyboardInterrupt:
        q1.stop()
        q2.stop()

else:
    # S3 + Delta Lake İdempotent Yazma + Checkpoint (Exactly-Once)
    def s3_delta_yaz_1(batch_df, batch_id):
        if batch_df.count() > 0:
            batch_df.write.format("delta").mode("append") \
                .option("txnAppId", "satis_akis_q1") \
                .option("txnVersion", batch_id) \
                .save("s3a://islenmis/akis_ciro_delta/")

    def s3_delta_yaz_2(batch_df, batch_id):
        if batch_df.count() > 0:
            batch_df.write.format("delta").mode("append") \
                .option("txnAppId", "satis_akis_q2") \
                .option("txnVersion", batch_id) \
                .save("s3a://islenmis/akis_stok_delta/")

    q1 = soru1_df.writeStream \
        .outputMode("update") \
        .option("checkpointLocation", "s3a://islenmis/checkpoints/akis_ciro/") \
        .foreachBatch(s3_delta_yaz_1) \
        .start()

    q2 = soru2_df.writeStream \
        .outputMode("update") \
        .option("checkpointLocation", "s3a://islenmis/checkpoints/akis_stok/") \
        .foreachBatch(s3_delta_yaz_2) \
        .start()

    spark.streams.awaitAnyTermination()