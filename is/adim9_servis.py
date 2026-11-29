import csv
import time
from pymongo import MongoClient, ASCENDING, DESCENDING

# Docker içi ve Windows yerel bağlantıyı otomatik dene
baglanti_adresleri = [
    "mongodb://localhost:27017/",
    "mongodb://servis:27017/",
    "mongodb://mongo:27017/",
    "mongodb://mongodb:27017/"
]

client = None
for uri in baglanti_adresleri:
    try:
        c = MongoClient(uri, serverSelectionTimeoutMS=2000)
        c.admin.command("ping")
        client = c
        print(f"MongoDB baglantisi basarili: {uri}")
        break
    except Exception:
        continue

if client is None:
    raise RuntimeError("MongoDB servisine baglanilamadi. 'docker compose --profile servis up -d' komutunu kontrol edin.")

db = client["bsm461_satis_servis"]
col_iade = db["magaza_saatlik_iade"]
col_urun = db["urun_gelir_ozet"]

# 1. SORU 3 SONUÇLARINI GÖMÜLÜ (EMBEDDED) DOKÜMAN OLARAK YAZ (IDEMPOTENT UPSERT)
sayac_iade = 0
with open("kanit/soru3_sonuc.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        magaza_id = int(r["magaza_id"])
        saat = int(r["saat"])
        dokuman = {
            "_id": f"M{magaza_id:02d}_S{saat:02d}",
            "magaza": {
                "magaza_id": magaza_id,
                "sehir": r["sehir"]
            },
            "saat": saat,
            "metrikler": {
                "toplam_satis": int(float(r["toplam_satis"])),
                "toplam_iade": int(float(r["toplam_iade"])),
                "iade_orani": float(r["iade_orani"])
            }
        }
        col_iade.replace_one({"_id": dokuman["_id"]}, dokuman, upsert=True)
        sayac_iade += 1

# 2. SORU 4 SONUÇLARINI GÖMÜLÜ (EMBEDDED) DOKÜMAN OLARAK YAZ (IDEMPOTENT UPSERT)
sayac_urun = 0
with open("kanit/soru4_sonuc.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        urun_id = int(r["urun_id"])
        dokuman = {
            "_id": f"U{urun_id:04d}",
            "urun_id": urun_id,
            "urun_bilgi": {
                "kategori": r["kategori"],
                "marka": r["marka"]
            },
            "toplam_gelir": float(r["toplam_gelir"])
        }
        col_urun.replace_one({"_id": dokuman["_id"]}, dokuman, upsert=True)
        sayac_urun += 1

# 3. ERİŞİM DESENLERİNE UYGUN İNDEKSLER
col_iade.create_index([("magaza.magaza_id", ASCENDING), ("saat", ASCENDING)])
col_iade.create_index([("metrikler.iade_orani", DESCENDING)])
col_urun.create_index([("urun_bilgi.kategori", ASCENDING), ("toplam_gelir", DESCENDING)])

print(f"Yazilan kayit sayisi -> magaza_saatlik_iade: {sayac_iade}, urun_gelir_ozet: {sayac_urun}")

# 4. SERVİS SORGUSU p50 ve p99 GECİKME ÖLÇÜMÜ (100 SORGU)
sureler_ms = []
for _ in range(100):
    t0 = time.perf_counter()
    # Erişim Deseni 1: Mağaza-Saat tekil okuma + Top 5 yüksek iade listesi
    _ = col_iade.find_one({"_id": "M15_S09"})
    _ = list(col_urun.find().sort("toplam_gelir", DESCENDING).limit(5))
    sureler_ms.append((time.perf_counter() - t0) * 1000)

sureler_ms.sort()
p50 = round(sureler_ms[49], 2)
p99 = round(sureler_ms[98], 2)

print(f"\n=== SERVİS SORGUSU GECİKME ÖLÇÜMÜ (100 İstek) ===")
print(f"p50 (Medyan) Gecikme : {p50} ms")
print(f"p99 Gecikme          : {p99} ms")
print("\nOrnek Dokuman (magaza_saatlik_iade):", col_iade.find_one())
print("Ornek Dokuman (urun_gelir_ozet)     :", col_urun.find_one())