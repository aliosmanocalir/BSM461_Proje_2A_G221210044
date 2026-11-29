import csv
import matplotlib.pyplot as plt

# Grafik 1: Saatlik İade Oranları (Soru 3)
etiketler1, oranlar1 = [], []
with open("kanit/soru3_sonuc.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        etiketler1.append(f"M{r['magaza_id']} ({r['sehir']}) - {r['saat']}:00")
        oranlar1.append(float(r["iade_orani"]))

plt.figure(figsize=(10, 5))
plt.barh(etiketler1[::-1], oranlar1[::-1], color="#d9534f")
plt.xlabel("İade Oranı (%)")
plt.title("Soru 3: Saatlik Dilimlere Göre En Yüksek İade Oranına Sahip İlk 10 Mağaza")
plt.tight_layout()
plt.savefig("kanit/grafik1_iade_orani.png", dpi=150)
plt.close()

# Grafik 2: En Çok Gelir Getiren İlk 10 Ürün (Soru 4)
etiketler2, gelirler2 = [], []
with open("kanit/soru4_sonuc.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        etiketler2.append(f"Ürün #{r['urun_id']} ({r['kategori']} / {r['marka']})")
        gelirler2.append(float(r["toplam_gelir"]) / 1e6)

plt.figure(figsize=(10, 5))
plt.barh(etiketler2[::-1], gelirler2[::-1], color="#2b7bba")
plt.xlabel("Toplam Gelir (Milyon TL)")
plt.title("Soru 4: En Çok Gelir Getiren İlk 10 Ürün")
plt.tight_layout()
plt.savefig("kanit/grafik2_en_iyi_urunler.png", dpi=150)
plt.close()

print("Grafikler kanit/ klasorune kaydedildi!")