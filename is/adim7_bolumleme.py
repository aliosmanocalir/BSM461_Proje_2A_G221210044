from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as _sum, pmod, hash as _hash, concat_ws, floor, rand

spark = SparkSession.builder \
    .appName("Adim7_Bolumleme_G221210044") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Hızlı ölçüm için Adım 6'da oluşturduğumuz temiz Parquet verisini oku
df = spark.read.parquet("s3a://islenmis/satis_zstd/").cache()
toplam = df.count()

def denge_olc(dataframe, sutun_adi, bolum_sayisi=8):
    # 1. En büyük anahtarın toplam içindeki yüzdesi
    anahtar_sayilari = dataframe.groupBy(sutun_adi).count()
    en_buyuk = anahtar_sayilari.orderBy(col("count").desc()).first()["count"]
    en_buyuk_yuzde = (en_buyuk / toplam) * 100

    # 2. 8 bölüme hash ile dağıtınca en dolu bölüm / ortalama
    bolum_sayilari = dataframe \
        .withColumn("bolum", pmod(_hash(col(sutun_adi)), bolum_sayisi)) \
        .groupBy("bolum").count().collect()
    
    sayilar = [r["count"] for r in bolum_sayilari]
    max_bolum = max(sayilar)
    ort_bolum = toplam / bolum_sayisi
    dengesizlik = max_bolum / ort_bolum
    return en_buyuk_yuzde, dengesizlik

print("\n=== 1 & 2. ADAY ANAHTARLARIN DENGE ÖLÇÜMÜ (8 BÖLÜM) ===")
adaylar = ["magaza_id", "urun_id", "tarih", "tur"]
sonuclar = {}
for aday in adaylar:
    yuzde, oran = denge_olc(df, aday)
    sonuclar[aday] = (yuzde, oran)
    print(f"Anahtar: {aday:12s} | En büyük anahtar: %{yuzde:6.2f} | En dolu / Ort: {oran:.3f}")

print("\n=== 3. SICAK NOKTA ÇÖZÜMÜ (ÖNCE / SONRA) ===")
# En çarpık anahtarı bul (genelde 'urun_id' veya 'tur')
en_carpik = max(sonuclar, key=lambda k: sonuclar[k][1])
print(f"En dengesiz anahtar tespit edildi: {en_carpik} (Önce -> En dolu/Ort: {sonuclar[en_carpik][1]:.3f})")

# Çözüm A: Bileşik anahtar (magaza_id + tarih)
bilesik_df = df.withColumn("bilesik_anahtar", concat_ws("_", col("magaza_id"), col("tarih")))
b_yuzde, b_oran = denge_olc(bilesik_df, "bilesik_anahtar")
print(f"Çözüm A (Bileşik: magaza_id_tarih) | En büyük: %{b_yuzde:6.2f} | En dolu / Ort: {b_oran:.3f}")

# Çözüm B: Tuzlama (Salting) - En çarpık anahtara 0-7 arası rastgele tuz ekleme
tuzlu_df = df.withColumn("tuzlu_anahtar", concat_ws("_", col(en_carpik), (floor(rand(42) * 8)).cast("int")))
t_yuzde, t_oran = denge_olc(tuzlu_df, "tuzlu_anahtar")
print(f"Çözüm B (Tuzlama: {en_carpik}_tuz) | En büyük: %{t_yuzde:6.2f} | En dolu / Ort: {t_oran:.3f}")

print("\n=== 4. TEKRAR EDEN OLAYLARIN SONUCA ETKİSİ (HAM VERİ) ===")
ham_df = spark.read.json("s3a://ham/satis/")
ham_satir = ham_df.count()
ham_ciro = ham_df.filter(col("tur") == "satis").agg(_sum(col("adet") * col("birim_fiyat"))).first()[0]

tekil_df = ham_df.dropDuplicates(["siparis_id", "tur"])
tekil_satir = tekil_df.count()
tekil_ciro = tekil_df.filter(col("tur") == "satis").agg(_sum(col("adet") * col("birim_fiyat"))).first()[0]

tekrar_sayisi = ham_satir - tekil_satir
ciro_farki = ham_ciro - tekil_ciro
ciro_sapma_yuzde = (ciro_farki / tekil_ciro) * 100

print(f"Ham satır sayısı      : {ham_satir}")
print(f"Tekil satır sayısı    : {tekil_satir}")
print(f"Tekrar eden olay      : {tekrar_sayisi}")
print(f"Tekrarlı toplam ciro  : {ham_ciro:,.2f}")
print(f"Tekilsiz toplam ciro  : {tekil_ciro:,.2f}")
print(f"Ciro farkı (sapma)    : {ciro_farki:,.2f} (%{ciro_sapma_yuzde:.3f})")

spark.stop()