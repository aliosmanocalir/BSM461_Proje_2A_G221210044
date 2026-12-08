# BSM 461 Büyük Veriye Giriş — Dönem Projesi
## Şablon 2: Gerçek Zamanlı Satış ve Stok Takibi (Grup G221210044 · Şube 2A)

Bu depo, bir mağaza zincirinin satış, iade ve stok girişi olaylarını uçtan uca işleyen toplu (Batch) ve gerçek zamanlı (Streaming) büyük veri hattını içerir. Sistem tek komutla Docker üzerinde ayağa kalkar: Apache Kafka 4.0.0 (KRaft), SeaweedFS S3 4.48, Apache Spark 3.5.3, Delta Lake 3.2.1, MongoDB 7.0, Elasticsearch 8.15.3 ve Kibana 8.15.3.

- **Grup Kodu / Şube:** `G221210044` / `2A`
- **Grup Üyeleri:** Yunus Emre Sevindik (`G221210044`), Ali Osman Öcalır (`B221210404`), Demir Kılıç (`B231210093`)
- **Açık Kod Deposu:** `https://github.com/aliosmanocalir/BSM461_Proje_2A_G221210044`

## 1. Gereksinimler

| | En az | Önerilen |
|---|---|---|
| Bellek (RAM) | 8 GB (yalnızca çekirdek kit) | 16 GB |
| Docker'a ayrılan bellek | **5 GB** (çekirdek kit) | **7 GB** (Elasticsearch, Kibana ve MongoDB ile) |
| Boş disk | 10 GB | 20 GB |
| Yazılım | Docker Desktop (Windows / macOS) ya da Docker Engine + Compose (Linux) | — |
| İnternet | İlk kurulumda imajlar (~3 GB) ve Spark kütüphaneleri (~300 MB) indirilir | — |

**Docker'a ayrılan bellek** Docker Desktop → *Settings* → *Resources* → *Memory* bölümünden ayarlanır.
Windows'ta (WSL 2) bu ayar yoktur; WSL varsayılan olarak bilgisayar belleğinin yarısını kullanır — 8 GB'lık bir
bilgisayarda 4 GB yetmez. `%UserProfile%\.wslconfig` dosyasına şunu yazıp `wsl --shutdown` ile yeniden başlatın:

```ini
[wsl2]
memory=5GB
```

**Ölçülen bellek kullanımı** (aynı anda, tepe değer; Apple M4, 2026-10-05):

| Durum | Kafka | S3 | Spark | Elasticsearch | Kibana | MongoDB | **Toplam** |
|---|---|---|---|---|---|---|---|
| Çekirdek, boşta | 0,5 GB | 0,1 GB | — | | | | **0,7 GB** |
| Çekirdek, yük altında ¹ | 0,6 GB | 0,4 GB | 2,6 GB | | | | **3,5 GB** |
| Hepsi açık, boşta | 0,6 GB | 0,2 GB | — | 1,3 GB | 1,0 GB | 0,2 GB | **3,3 GB** |
| Hepsi açık, yük altında ² | 0,6 GB | 0,4 GB | 2,3 GB | 1,3 GB | 0,9 GB | 0,2 GB | **5,3 GB** |

¹ Üretici saniyede 500 olay + akış işi + aynı anda bir toplu iş. ² Buna ek olarak arama örneği 20.000 haber indeksliyor.

Docker'ın kendisi de yaklaşık 0,5 GB kullanır; önerilen değerler bu yüzden toplamın biraz üstündedir.
**En çok belleği Spark yer** — her `spark-submit` yaklaşık 1–1,3 GB'lık ayrı bir süreç açar. Belleğiniz azsa
aynı anda **tek** Spark işi çalıştırın ve kullanmadığınız Kibana'yı kapatın (`docker compose stop kibana`, 1 GB kazandırır).

**Windows:** Docker Desktop'ı **WSL 2** arka ucuyla kurun. Komutları **PowerShell** ya da **WSL terminali**nde
çalıştırın. `dogrula.sh` yalnızca WSL ya da Git Bash içinde çalışır; PowerShell'de 4. adımdaki
`docker compose exec araclar python araclar/dogrula.py` komutunu kullanın.

---

## 2. Kurulum — beş adım

```bash
```bash
# 1) Depoyu klonlayın ve proje klasörüne girin
git clone [https://github.com/aliosmanocalir/BSM461_Proje_2A_G221210044.git](https://github.com/aliosmanocalir/BSM461_Proje_2A_G221210044.git)
cd BSM461_Proje_2A_G221210044

# 2) Çekirdek servisleri, MongoDB (--profile servis) ile Elasticsearch + Kibana'yı (--profile pano) başlatın
docker compose --profile servis --profile pano up -d

# 3) Kapsayıcıların durumuna bakın — kafka ve s3 "healthy" olmalı
docker compose ps

# 4) Ortamı doğrulayın (Linux / macOS / WSL)
./dogrula.sh --tam

# Windows PowerShell için eşdeğer doğrulama komutları:
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```


---

## 3. Kitte ne var?

| Servis | Ne işe yarar | Bilgisayarınızdan adresi | Hafta |
|---|---|---|---|
| `kafka` | Olay günlüğü — Kafka 4.0, ZooKeeper'sız (KRaft), tek düğüm | `localhost:9092` | H10 |
| `s3` | S3 uyumlu nesne deposu (SeaweedFS); kovalar `ham`, `islenmis`, `tablolar` | `http://localhost:8333` | H4 |
| `spark` | Spark 3.5 tezgâhı: toplu ve akış işleri buradan çalışır; Kafka, S3 ve Delta Lake hazır | Spark UI: `http://localhost:4040` (iş çalışırken) | H6, H7, H9, H11 |
| `araclar` | Python araçları: veri üretici, doğrulama, DuckDB, arama örneği | — | — |
| `elasticsearch` | Arama ve log analitiği (`--profile arama`) | `http://localhost:9200` | H8 |
| `kibana` | Pano (`--profile pano`, isteğe bağlı; Elasticsearch'i de açar — Kibana yalnızca oradaki veriyi gösterir) | `http://localhost:5601` | H8 |
| `mongo` | Servis deposu örneği: MongoDB 7 (`--profile servis`, isteğe bağlı) | `mongodb://localhost:27017` | H8 |

**S3 erişim bilgileri** (yalnızca yerel geliştirme için): anahtar `bsm461`, gizli anahtar `bsm461-gizli`.

### Dosyalar

```
BSM461_Proje_2A_G221210044/
├── docker-compose.yml        bütün servisler (Kafka, SeaweedFS S3, Spark, MongoDB, Elasticsearch, Kibana)
├── spark-defaults.conf       Spark'ın Kafka / S3 / Delta ayarları
├── log4j2.properties         Spark'ın ekrana yazdığı günlükleri kısar
├── dogrula.sh                ortam denetimi (Linux/macOS/WSL)
├── bin/spark-submit          sessiz spark-submit sarmalayıcısı
├── araclar/
│   ├── uretici.py            satış/iade/stok verisi üreticisi (akış ve toplu)
│   ├── senaryo.py            G221210044 senaryo kartı
│   ├── dogrula.py            çekirdek ortam denetimi
│   └── ...                   yardımcı araçlar, Dockerfile, s3.json
├── is/
│   ├── dogrula_spark.py      Spark / S3 / Delta / Kafka doğrulama betiği
│   ├── adim6_olcum.py        JSON → Parquet (snappy, zstd, gzip), boyut/süre ve kirli veri ölçümü
│   ├── adim7_bolumleme.py    aday bölüm anahtarları, sıcak nokta çözümü ve tekrarların ciroya etkisi
│   ├── toplu_is.py           S3 ve S4 toplu sorguları, explain() planı, performans ölçümü ve CSV çıktıları
│   ├── adim9_servis.py       MongoDB servis deposu yazımı ve p50/p99 gecikme ölçümü
│   ├── adim10_delta.py       Delta Lake sürümleme (v0, v1), DESCRIBE HISTORY ve zaman yolculuğu
│   ├── adim10_atomik_deney.py Delta Lake vs çıplak Parquet yarıda kesme (atomiklik) deneyi
│   ├── akis_iskelet.py       Spark Structured Streaming (10 dk kayan pencere, watermark, tekilleştirme, S3 Delta)
│   ├── adim11_kontrol.py     akış S3 Delta çıktı ve checkpoint/sürüm kontrolü
│   ├── adim12_arama_pano.py  Elasticsearch Türkçe analizör, arama ve toplama sorguları
│   ├── grafik_ciz.py         toplu analiz grafiklerinin üretilmesi (S3 ve S4)
│   └── adim13_akis_grafik.py akış pencere olay sayısı grafiğinin üretilmesi
└── kanit/                    olcumler.csv, explain-1.txt, sorgu CSV'leri, mimari şemalar ve ekran görüntüleri
```



---

## 4. Veri üretici

> 🔑 **Grup kodumuz:** `G221210044` (şablon: `satis`). Üretici bu kodla her seferinde aynı veriyi üretir.
>
> ```bash
> docker compose exec araclar python araclar/senaryo.py --grup G221210044 --sablon satis
> ```

Dört şablonun her biri için gerçekçi olaylar üretir. **Bilerek kusurlu** veri üretir; çünkü gerçek veri öyledir
ve raporunuzda bu kusurları ele almanız beklenir.
Ayrıca veride gerçek sistemlerdeki gibi **desenler** vardır (saate ve güne bağlı değişimler, ani olaylar);
bunları kodda değil, **verinizde** gösterin — her bulgu bir sorgu ve bir ölçümle desteklenmeli. Satış şablonunda toplu üretim, ürünlerin başlangıç stoğunu
`s3://ham/satis_baslangic_stok.csv` dosyasına da yazar.

**Boyut tabloları.** Toplu üretim, olaylarla birleştirmeniz (join) için küçük tabloları da yazar:

| Şablon | Dosya (`s3://ham/boyut/<şablon>/`) | Join anahtarı | Sütunlar |
|---|---|---|---|
| `log` | `ip_bilgisi.csv` (2.000 satır) | `ip` | ulke, kurum_turu |
| `satis` | `urunler.csv` (500) · `magazalar.csv` (20) | `urun_id` · `magaza_id` | kategori, marka, birim_maliyet · sehir, metrekare |
| `iot` | `sensorler.csv` (200) | `sensor_id` | bolge, model, kurulum_yili |
| `haber` | `kaynaklar.csv` (6) | `kaynak` | tur, sehir, kurulus_yili |

**Üretici ayarları (akış).** Varsayılan `acks=all` ve idempotent üreticidir. Denemek için `--acks 0|1|all` ve
`--idempotent-kapali` (idempotent üretici yalnızca `acks=all` ile çalışır; başka değerde kendiliğinden kapanır).

```bash
# Toplu: S3'e 14 günlük 3.000.000 ham satış/iade/stok olayı ve boyut tabloları
docker compose exec araclar python araclar/uretici.py --grup G221210044 --sablon satis --toplu 3000000 --gun 14

# Akış: Kafka 'satislar' konusuna saniyede ~50 canlı olay (Ctrl+C ile durur)
docker compose exec araclar python araclar/uretici.py --grup G221210044 --sablon satis --hiz 50

# Kırılma deneyi örneği (geç veri oranı %50):
docker compose exec araclar python araclar/uretici.py --grup G221210044 --sablon satis --hiz 50 --gec-orani 0.5
```

| Şablon | Kafka konusu | Anahtar | Alanlar |
|---|---|---|---|
| `log` | `web-loglari` | `ip` | olay_zamani, ip, yontem, yol, durum, bayt, sure_ms, ajan |
| `satis` | `satislar` | `urun_id` | olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur |
| `iot` | `sensorler` | `sensor_id` | olay_zamani, sensor_id, bolge, sicaklik, nem, titresim |
| `haber` | `haberler` | `kaynak` | olay_zamani, haber_id, kaynak, kategori, baslik, metin |

**Bilerek konan kusurlar:**

| Kusur | Varsayılan | Değiştirmek için | Hangi haftayla ilgili |
|---|---|---|---|
| **Çarpık anahtar:** birkaç anahtar olayların çoğunu üretir | hep açık | — | H3 sıcak nokta, H7 çarpıklık |
| **Geç olay** (yalnızca akışta): `olay_zamani` gönderildiği andan birkaç dakika önce | senaryo kartınızdaki oran ve gecikme | `--gec-orani 0.2` · `--gec-en-fazla-dk 10` | H11 watermark |
| **Tekrar:** aynı olay iki kez gönderilir (akışta) ya da yazılır (toplu) | %0,2 | `--tekrar-orani` | H10–H11 teslim garantisi, H3 idempotentlik |
| **Kirli kayıt:** eksik alan ya da boş değer | %0,2 | `--kirli-orani` | H4–H7 temizleme (Z10) |

Aynı grup kodu her çalıştırmada **aynı** veriyi üretir; ölçümlerinizi karşılaştırmak için ayrıca bir şey yapmanız gerekmez.

> ℹ️ Akışta üreticinin yazdığı "gönderilen" sayısına tekrar eden olaylar **dahil değildir**; Kafka'daki ve
> çıktınızdaki olay sayısı bu yüzden biraz fazla çıkabilir.

---

## 5. İşleri çalıştırmak

# 1) Senaryo kartı ve 14 günlük 3.000.000 ham satış verisi üretimi
docker compose exec araclar python araclar/senaryo.py --grup G221210044 --sablon satis
docker compose exec araclar python araclar/uretici.py --grup G221210044 --sablon satis --toplu 3000000 --gun 14

# 2) Toplu hat (Batch), bölümleme, Delta Lake, servis deposu ve arama/pano
docker compose exec spark spark-submit is/adim6_olcum.py        # JSON→Parquet (snappy/zstd/gzip) ve kirli veri
docker compose exec spark spark-submit is/adim7_bolumleme.py    # bölüm anahtarı, sıcak nokta, tekrar etkisi
docker compose exec spark spark-submit is/toplu_is.py           # S3/S4 sorguları, explain(), performans, CSV
docker compose exec spark spark-submit is/adim10_delta.py       # Delta sürümleri ve zaman yolculuğu
docker compose exec araclar python is/adim9_servis.py           # MongoDB servis deposu + p50/p99 gecikme
docker compose exec araclar python is/adim12_arama_pano.py      # Elasticsearch Türkçe analizör, arama ve toplama
docker compose exec araclar python is/grafik_ciz.py             # Analiz grafikleri (gerekirse: pip install matplotlib)

# 3) Akış hattı (Streaming — iki ayrı terminalde)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 6 --replication-factor 1
# Terminal 1 (Üretici):
docker compose exec araclar python araclar/uretici.py --grup G221210044 --sablon satis --hiz 50
# Terminal 2 (Spark Structured Streaming → S3 Delta):
docker compose exec spark spark-submit is/akis_iskelet.py --cikti s3

# 4) Akış çıktısı ve yeniden başlatma / Delta sürüm kontrolü
docker compose exec spark spark-submit is/adim11_kontrol.py

Arayüzler:

Spark UI (iş çalışırken): http://localhost:4040

Kibana Panosu: http://localhost:5601

Elasticsearch: http://localhost:9200 · MongoDB: mongodb://localhost:27017 · SeaweedFS S3: http://localhost:8333

ℹ️ Not: is/adim9_servis.py ve is/grafik_ciz.py host üzerinde çalışır (pymongo ve matplotlib gerektirir). adim9_servis.py içinde bağlantı adresi mongo:27017 olarak ayarlandıysa docker compose exec araclar python is/adim9_servis.py ile çalıştırın.

---

## 6. Durdurmak ve temizlemek

```bash
docker compose stop                                   # durdur, sonra "docker compose start" ile devam
docker compose --profile arama --profile pano --profile servis down      # kapsayıcıları kaldır — VERİ DURUR
docker compose --profile arama --profile pano --profile servis down -v   # kapsayıcıları ve BÜTÜN VERİYİ sil (geri alınamaz)
```

---

## 7. Sık karşılaşılan sorunlar

| Belirti | Neden | Çözüm |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop kapalı | Docker Desktop'ı açın, simgesi "running" olana kadar bekleyin |
| `port is already allocated` (9092, 8333, 9200, 5601, 4040, 27017) | Bilgisayarınızda başka bir program o portu kullanıyor | O programı kapatın ya da `docker-compose.yml`'de `"9092:9092"` gibi satırların **sol** tarafını değiştirin |
| Kafka ya da Elasticsearch hemen kapanıyor, günlükte `SIGILL` | Apple **M4** işlemcili Mac'lerde Docker içindeki Java'nın bilinen sorunu | Kit bu sorunu `-XX:UseSVE=0` ayarıyla zaten çözüyor. `docker-compose.yml`'deki `JAVA_TOOL_OPTIONS` / `CLI_JAVA_OPTS` satırlarını silmeyin |
| Elasticsearch `exited (137)` | Docker'a ayrılan bellek yetmiyor | Docker'ın belleğini 7 GB'a çıkarın ya da Kibana'yı açmayın |
| `dogrula.sh: /bin/bash^M: bad interpreter` | Dosya Windows satır sonlarıyla kaydedilmiş | Dosyayı LF satır sonuyla kaydedin, ya da `docker compose exec araclar python araclar/dogrula.py` kullanın |
| Spark ilk çalıştırmada uzun süre bekliyor | Kütüphaneler indiriliyor (~300 MB) | Bir kez olur; sonra önbellekten gelir |
| Spark: `No writable volumes` / `Status Code: 500` S3 hatası | S3 diski dolu | `docker system df` ile yer açın; gerekirse `down -v` (veri silinir) |
| Akış işi hiçbir şey yazmıyor | Üretici çalışmıyor ya da konu adı yanlış | Üreticinin çalıştığı terminale bakın; `--sablon` iki tarafta aynı olmalı |
| Pencere sonuçları "eksik" | Watermark geç olayları atıyor | Bu bir hata değil, **sizin karar vermeniz gereken** ödünleşim (H11) |


---

## 8. Bilinçli sadeleştirmeler — raporunuzda tartışın

Kit **tek bilgisayarda** çalışmak için sadeleştirildi. Gerçek bir sistemde bunların hepsi farklıdır, ve
"Bu sistem nerede kırılır?" bölümünüz için iyi başlangıç noktalarıdır:

- Kafka **tek düğüm, tek kopya** (`replication factor = 1`): düğüm ölürse veri gider. Üretimde 3 olur (H3, H10).
- S3 **tek düğüm**: çoğaltma yok (H3, H4).
- Spark `local[*]` kipinde: sürücü ve yürütücüler aynı süreçte; gerçek küme yok (H6).
- Elasticsearch **tek düğüm, replika 0**: küme sarı ya da yeşil görünür, ama kopyası yoktur (H8, H3).
- Güvenlik **kapalı**: şifre ve TLS yok. Asla internete açık bir makinede böyle çalıştırmayın.
