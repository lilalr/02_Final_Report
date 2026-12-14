# Analisis Perubahan Pola Permintaan, Tarif, dan Durasi Perjalanan Yellow Taxi NYC Sebelum dan Sesudah Congestion Pricing di New York City (Apache Spark)

Proyek Akhir Analisis Big Data, Kelas B

**Anggota kelompok**
Ifa Asmarani Rosalba | 20230140015
Lailatul Ramadhani | 20230140041

Nomor kelompok: 02

---

## 1. Deskripsi Proyek

Pada awal 2025, New York City menerapkan *congestion pricing*, yaitu biaya tambahan bagi kendaraan yang masuk ke zona padat di Manhattan (di bawah 60th Street). Proyek ini membandingkan perjalanan taksi kuning (Yellow Taxi) **Oktober 2024 (sebelum kebijakan)** dengan **Oktober 2026 (sesudah kebijakan)**.

**Pertanyaan analisis**
1. Apakah jumlah dan pola permintaan perjalanan per jam berubah?
2. Apakah tarif, jarak, dan durasi perjalanan berubah?
3. Zona penjemputan mana yang berubah paling jelas?
4. Seberapa besar congestion fee yang dikenakan pada perjalanan?
5. Seberapa akurat model memprediksi tarif perjalanan?

**Alasan memilih Oktober.** Jumlah baris 22 file (Januari-Desember 2024 dan Januari-Oktober 2026) dicek terlebih dahulu dari metadata Parquet. Oktober adalah bulan dengan perjalanan terbanyak di kedua tahun (3,68 juta di 2024 dan 4,14 juta di 2026). Karena bulannya sama, perbandingan tidak terpengaruh musim. Sudah di cek di bagian 2 notebook. Perbedaan antara 2024 dan 2026 menunjukkan perubahan yang terjadi, bukan bukti bahwa congestion pricing adalah satu-satunya penyebab. Inflasi, perubahan tarif, dan perubahan perilaku penumpang juga dapat berperan.

---

## 2. Sumber Data

| Keterangan | Isi |
|---|---|
| Nama dataset | NYC TLC Trip Record Data - Yellow Taxi |
| Penyedia | New York City Taxi & Limousine Commission (NYC TLC) |
| Tautan | https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page |
| Format | Apache Parquet |
| File yang dipakai | `yellow_tripdata_2024-10.parquet` dan `yellow_tripdata_2026-10.parquet` |
| Lisensi / izin | Data publik yang dirilis NYC TLC. Ketentuan penggunaan mengikuti halaman TLC di atas. |
| Tabel zona | `taxi_zone_lookup.csv` (nama zona dan borough dari TLC) |

**Karakteristik dataset**

| Keterangan | Oktober 2024 | Oktober 2026 | Total |
|---|---|---|---|
| Baris mentah | 3.833.771 | 4.366.094 | 8.199.865 |
| Baris setelah cleaning | 3.679.544 | 4.113.489 | 7.793.033 |

Jumlah kolom pada data gabungan yang diproses di notebook adalah **14 kolom** (8 kolom awal yang dipilih ditambah 6 kolom turunan), dengan ukuran total dua file Parquet sebesar **132,9 MB**.

**Kolom yang digunakan (8 kolom)**

| Kolom | Keterangan |
|---|---|
| `tpep_pickup_datetime` | Waktu penjemputan |
| `tpep_dropoff_datetime` | Waktu pengantaran |
| `PULocationID` | Lokasi penjemputan |
| `DOLocationID` | Lokasi tujuan |
| `trip_distance` | Jarak perjalanan (mil) |
| `fare_amount` | Tarif perjalanan (USD) |
| `total_amount` | Total pembayaran (USD) |
| `cbd_congestion_fee` | Biaya congestion fee (USD). Kolom ini belum ada di data 2024 dan diisi 0. |

---

## 3. Arsitektur dan Alur Pipeline

Pemrosesan bersifat **batch**.

```
NYC TLC (Parquet)  ->  Google Drive (data/raw)  ->  PySpark (baca + gabung)
      ->  EDA + Cleaning  ->  Parquet bersih + CSV agregat (data/processed)
      ->  Spark MLlib (prediksi tarif)  ->  Tableau Public (dashboard)
```

| No | Tahap | Penjelasan | Tools |
|---|---|---|---|
| 1 | Lingkungan | Notebook berjalan di cloud | Google Colab |
| 2 | Pengambilan data | Unduh 2 file Parquet dari situs resmi TLC | Python (`urllib`) |
| 3 | Penyimpanan | Data mentah disimpan di `data/raw` | Google Drive |
| 4 | Pemrosesan | Baca, pilih 8 kolom, seragamkan tipe, gabung | PySpark |
| 5 | EDA | Tipe data, statistik, jumlah baris | PySpark |
| 6 | Cleaning | Hapus null, duplikat, dan nilai tidak valid | PySpark |
| 7 | Penyimpanan hasil | Parquet bersih dan CSV agregat untuk dashboard | Google Drive |
| 8 | Pemodelan | Prediksi tarif | Spark MLlib |
| 9 | Visualisasi | Dashboard interaktif | Tableau Public |

---

## 4. Langkah Pra-pemrosesan

Aturan pembersihan yang diterapkan:

- Hapus baris dengan nilai kosong pada kolom wajib; `cbd_congestion_fee` yang kosong diisi 0
- Hapus data duplikat
- Tarif (`fare_amount`) dan total bayar (`total_amount`) harus lebih dari 0
- Jarak lebih dari 0 dan maksimal 100 mil (nilai ekstrem dianggap salah catat)
- Durasi lebih dari 0 dan maksimal 180 menit
- `cbd_congestion_fee` tidak boleh negatif
- Hanya perjalanan dengan tanggal penjemputan Oktober 2024 dan Oktober 2026 yang dipakai

Kolom turunan yang dibuat: `tahun`, `bulan`, `jam`, `hari_minggu`, `durasi_menit`, `periode` (Sebelum/Sesudah).

---

## 5. Hasil Utama

**Perbandingan Oktober 2024 vs Oktober 2026**

| Metrik | Okt 2024 | Okt 2026 | Perubahan |
|---|---|---|---|
| Jumlah perjalanan | 3.679.544 | 4.113.489 | +11,79% |
| Rata-rata tarif (USD) | 20,36 | 22,89 | +12,43% |
| Rata-rata total bayar (USD) | 29,38 | 32,09 | +9,22% |
| Rata-rata jarak (mil) | 3,49 | 3,65 | +4,58% |
| Median jarak (mil) | 1,80 | 2,06 | +14,44% |
| Rata-rata durasi (menit) | 17,81 | 18,87 | +5,95% |
| Rata-rata congestion fee (USD) | 0,00 | 0,568 | - |
| Perjalanan kena congestion fee | 0% | 75,7% | - |

**Pemodelan: prediksi tarif (`fare_amount`)**

- Fitur: `trip_distance`, `durasi_menit`, `jam`, `hari_minggu`, `is_sesudah`
- Data dipakai sampel 10% (seed 42), dibagi 80% latih dan 20% uji
- Random Forest: `numTrees=30`, `maxDepth=8`

| Model | RMSE | MAE | R² |
|---|---|---|---|
| Regresi Linear | 7,1444 | 3,0066 | 0,8442 |
| Random Forest | 7,4810 | 2,8531 | 0,8292 |

Kedua model menjelaskan sekitar 83-84% variasi tarif.

---

## 6. Dashboard

Dashboard dibuat di Tableau Public dengan empat visualisasi: line chart (perjalanan per jam), bar chart (tarif dan total bayar), bar chart (10 zona penjemputan teratas), dan scatter plot (prediksi vs tarif sebenarnya).

- Link dashboard: https://public.tableau.com/app/profile/lailatul.ramadhani/viz/DashboardYellowTaxi_17972140883100/Dashboard1
- Screenshot dan file pendukung ada di folder `dashboard/`

Data untuk dashboard (hasil notebook, bagian 9 dan 10):
- `agregat_waktu.csv`: ringkasan per periode dan jam
- `agregat_lokasi.csv`: ringkasan per periode dan zona penjemputan
- `prediksi_vs_aktual.csv`: sampel hasil prediksi Random Forest (1.467 baris)

---

## 7. Dependensi

Dijalankan di **Google Colab** (Python 3, Java sudah tersedia).

| Library | Fungsi |
|---|---|
| `pyspark` | Pemrosesan data dan Spark MLlib |
| `pandas` | Ringkasan dan ekspor CSV |
| `pyarrow`, `fsspec` | Membaca metadata Parquet dari URL |
| `matplotlib` | Grafik di notebook |

`pyspark` dipasang oleh cell pertama notebook. Library lain sudah tersedia di Colab.

Untuk dashboard: **Tableau Public** (gratis, dengan akun).

---

## 8. Cara Menjalankan

1. Buka `code/YellowTaxi_Oktober.ipynb` di Google Colab.
2. Jalankan cell dari atas ke bawah (**Runtime > Run all**) dan izinkan akses Google Drive saat diminta.
3. Bagian 1 membuat folder kerja di `MyDrive/Project_YellowTaxi/`.
4. Bagian 2 menghitung jumlah baris 22 bulan (alasan memilih Oktober).
5. Bagian 3 mengunduh dua file Parquet. File yang sudah ada tidak diunduh ulang.
6. Bagian 4 sampai 9: pemrosesan Spark, EDA, cleaning, perbandingan, dan ekspor CSV agregat.
7. Bagian 10 melatih model dan menghitung RMSE, MAE, R².
8. Jalankan cell ekspor `prediksi_vs_aktual.csv` (setelah model dilatih).
9. Unduh tiga CSV dari `data/processed/agregat/`, buka di Tableau Public, lalu buat dashboard.

Perkiraan waktu: beberapa menit untuk unduh dan cleaning, dan model sekitar 1 menit. Pengaturan bulan ada di variabel `BULAN = 10` pada bagian 1.

---
## 9. Struktur Repository & Berkas Proyek

Di repository GitHub (`02_Final_Report`):

```text
02_Final_Report/
├── README.md
├── YellowTaxi_Oktober.ipynb
└── [nama_screenshot_dashboard.png]
```

Untuk folder submission Google Drive (`02_Final_Report`), laporan, link github, dan link dashboard.

## 10. Keterbatasan

- Perbandingan hanya dilakukan pada satu bulan (Oktober) tiap tahun, sehingga belum menggambarkan pola sepanjang tahun.
- Perubahan jumlah perjalanan maupun tarif tidak dapat dipastikan sepenuhnya disebabkan oleh congestion pricing, karena faktor lain seperti inflasi, penyesuaian tarif, dan dinamika mobilitas juga berpengaruh.
- Cakupan data terbatas pada Yellow Taxi, sehingga tidak mewakili layanan taksi hijau maupun transportasi daring (seperti Uber dan Lyft).
- Baris dengan jarak lebih dari 100 mil atau durasi lebih dari 180 menit dihapus sebagai data tidak valid, sehingga perjalanan ekstrem yang sah berpotensi ikut tersaring.
- Model prediksi hanya dilatih menggunakan sampel 10% data dengan fitur yang relatif sederhana.
