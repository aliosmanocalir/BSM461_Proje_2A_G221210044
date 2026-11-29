import csv
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from elasticsearch import Elasticsearch, helpers
from ortak import ES_ADRES

es = Elasticsearch(ES_ADRES, request_timeout=30)

ORTAK_SETTINGS = {
    "number_of_shards": 1,
    "number_of_replicas": 0,
    "analysis": {
        "analyzer": {
            "turkce": {
                "type": "custom",
                "tokenizer": "standard",
                "filter": ["apostrophe", "turkish_lowercase", "turkish_stop", "turkish_stemmer"]
            }
        },
        "filter": {
            "turkish_lowercase": {"type": "lowercase", "language": "turkish"},
            "turkish_stop": {"type": "stop", "stopwords": "_turkish_"},
            "turkish_stemmer": {"type": "stemmer", "language": "turkish"}
        }
    }
}

# 1. İNDEKS: Mağaza Saatlik İade Analizi (Soru 3 Sonuçları)
INDEKS_IADE = "satis_iade_analiz"
if es.indices.exists(index=INDEKS_IADE):
    es.indices.delete(index=INDEKS_IADE)

es.indices.create(
    index=INDEKS_IADE,
    settings=ORTAK_SETTINGS,
    mappings={
        "dynamic": "strict",
        "properties": {
            "olay_zamani": {"type": "date"},
            "magaza_id": {"type": "integer"},
            "sehir": {"type": "keyword"},
            "saat": {"type": "integer"},
            "toplam_satis": {"type": "integer"},
            "toplam_iade": {"type": "integer"},
            "iade_orani": {"type": "float"},
            "aciklama": {"type": "text", "analyzer": "turkce"}
        }
    }
)

iade_belgeler = []
with open("kanit/soru3_sonuc.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        saat = int(r["saat"])
        sehir = r["sehir"]
        oran = float(r["iade_orani"])
        zaman = datetime(2026, 11, 17, saat, 0, 0, tzinfo=timezone.utc).isoformat()
        iade_belgeler.append({
            "_index": INDEKS_IADE,
            "_id": f"M{int(r['magaza_id']):02d}_S{saat:02d}",
            "_source": {
                "olay_zamani": zaman,
                "magaza_id": int(r["magaza_id"]),
                "sehir": sehir,
                "saat": saat,
                "toplam_satis": int(float(r["toplam_satis"])),
                "toplam_iade": int(float(r["toplam_iade"])),
                "iade_orani": oran,
                "aciklama": f"{sehir} mağazası saat {saat}:00 diliminde %{oran} oranında yüksek iadeler gerçekleşti."
            }
        })

helpers.bulk(es, iade_belgeler)
es.indices.refresh(index=INDEKS_IADE)

# 2. İNDEKS: En Çok Gelir Getiren Ürünler (Soru 4 Sonuçları)
INDEKS_URUN = "satis_urun_gelir"
if es.indices.exists(index=INDEKS_URUN):
    es.indices.delete(index=INDEKS_URUN)

es.indices.create(
    index=INDEKS_URUN,
    settings=ORTAK_SETTINGS,
    mappings={
        "dynamic": "strict",
        "properties": {
            "urun_id": {"type": "integer"},
            "kategori": {"type": "keyword"},
            "marka": {"type": "keyword"},
            "toplam_gelir": {"type": "double"},
            "aciklama": {"type": "text", "analyzer": "turkce"}
        }
    }
)

urun_belgeler = []
with open("kanit/soru4_sonuc.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        uid = int(r["urun_id"])
        kat = r["kategori"]
        marka = r["marka"]
        gelir = float(r["toplam_gelir"])
        urun_belgeler.append({
            "_index": INDEKS_URUN,
            "_id": f"U{uid:04d}",
            "_source": {
                "urun_id": uid,
                "kategori": kat,
                "marka": marka,
                "toplam_gelir": gelir,
                "aciklama": f"{kat} kategorisinde {marka} markalı ürün yüksek ciro ve satış geliri sağladı."
            }
        })

helpers.bulk(es, urun_belgeler)
es.indices.refresh(index=INDEKS_URUN)
print(f"Indeksleme tamamlandi -> {INDEKS_IADE}: {len(iade_belgeler)} kayit | {INDEKS_URUN}: {len(urun_belgeler)} kayit\n")

# 3. ANALİZÖR KARŞILAŞTIRMASI (Türkçe vs Standard)
ornek_sorgu = "mağazalarındaki iadeler"
tr_tokens = [t["token"] for t in es.indices.analyze(index=INDEKS_IADE, analyzer="turkce", text=ornek_sorgu)["tokens"]]
std_tokens = [t["token"] for t in es.indices.analyze(index=INDEKS_IADE, analyzer="standard", text=ornek_sorgu)["tokens"]]
print(f"=== ANALİZÖR KARŞILAŞTIRMASI ('{ornek_sorgu}') ===")
print(f"Türkçe Analizör   : {tr_tokens}")
print(f"Standard Analizör : {std_tokens}\n")

# 4. ARAMA SORGUSU (Full-Text Search + BM25)
arama_sonuc = es.search(
    index=INDEKS_IADE,
    query={"match": {"aciklama": "iadeler"}},
    size=5
)
print(f"=== 1. ARAMA SORGUSU ('iadeler' -> {arama_sonuc['hits']['total']['value']} eşleşme) ===")
for h in arama_sonuc["hits"]["hits"]:
    s = h["_source"]
    print(f"  Skor: {h['_score']:.2f} | Mağaza #{s['magaza_id']} ({s['sehir']}) Saat {s['saat']}:00 -> İade Oranı: %{s['iade_orani']}")

# 5. TOPLAMA SORGULARI (Aggregations)
agg_sehir = es.search(
    index=INDEKS_IADE,
    size=0,
    aggs={
        "sehir_bazli": {
            "terms": {"field": "sehir"},
            "aggs": {
                "ort_iade_orani": {"avg": {"field": "iade_orani"}},
                "toplam_iade_adedi": {"sum": {"field": "toplam_iade"}}
            }
        }
    }
)
print("\n=== 2A. TOPLAMA SORGUSU (Şehir Bazlı Ortalama İade Oranı) ===")
for b in agg_sehir["aggregations"]["sehir_bazli"]["buckets"]:
    print(f"  {b['key']:<10} -> Kayıt: {b['doc_count']} | Ort. İade Oranı: %{b['ort_iade_orani']['value']:.2f} | Toplam İade: {int(b['toplam_iade_adedi']['value'])}")

agg_kategori = es.search(
    index=INDEKS_URUN,
    size=0,
    aggs={
        "kategori_ciro": {
            "terms": {"field": "kategori"},
            "aggs": {
                "toplam_kategori_geliri": {"sum": {"field": "toplam_gelir"}}
            }
        }
    }
)
print("\n=== 2B. TOPLAMA SORGUSU (Kategori Bazlı Toplam Gelir) ===")
for b in agg_kategori["aggregations"]["kategori_ciro"]["buckets"]:
    print(f"  {b['key']:<12} -> Ürün Sayısı: {b['doc_count']} | Toplam Gelir: {b['toplam_kategori_geliri']['value']:,.2f} TL")