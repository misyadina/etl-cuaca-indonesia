## Dokumentasi Load dan Agregasi

## 1. Tujuan

Tahap Load merupakan tahap akhir dalam proses ETL yang bertujuan menyimpan data hasil Transform ke dalam format CSV agar dapat digunakan untuk analisis dan visualisasi data cuaca di Indonesia.

## 2. Input Data

Input berupa DataFrame hasil proses Transform yang telah melalui proses pembersihan data, penanganan missing value, penghapusan duplikat, standardisasi, dan validasi.

## 3. Proses Load

Proses Load menggunakan library Pandas untuk menyimpan data ke dalam direktori `data/processed/`. Penyimpanan dilakukan menggunakan fungsi `to_csv()` tanpa menyertakan indeks DataFrame.

## 4. Agregasi Data

Agregasi dilakukan menggunakan fungsi `groupby()` dan `agg()` pada Pandas dengan tiga tingkat pengelompokan:

- Agregasi harian berdasarkan kota dan tanggal.
- Agregasi bulanan berdasarkan kota dan bulan.
- Agregasi keseluruhan berdasarkan kota.

Statistik yang dihitung meliputi rata-rata suhu, suhu minimum, suhu maksimum, rata-rata kelembapan, total curah hujan, rata-rata kecepatan angin, dan jumlah observasi.

## 5. Validasi Kualitas Output

Validasi kualitas data dilakukan melalui:

- Pemeriksaan kelengkapan kolom wajib.
- Pemeriksaan missing value.
- Pemeriksaan duplikasi berdasarkan kota dan waktu.
- Pemeriksaan validitas nilai numerik.
- Pemeriksaan konsistensi jumlah observasi.
- Pemeriksaan konsistensi total curah hujan.
- Pemeriksaan keterbacaan file CSV.

## 6. Output

Proses Load dirancang untuk menghasilkan empat file:

| Nama File | Keterangan |
|---|---|
| weather_clean.csv | Data bersih hasil Transform |
| weather_daily.csv | Agregasi cuaca harian |
| weather_monthly.csv | Agregasi cuaca bulanan |
| weather_city_summary.csv | Ringkasan cuaca berdasarkan kota |

## 7. Integrasi dengan Prefect

Fungsi `load_data()` dirancang secara modular dengan menerima DataFrame hasil Transform sebagai parameter, sehingga dapat diintegrasikan ke dalam Prefect Flow pada tahap berikutnya.

## 8. Kesimpulan

Tahap Load dan agregasi dirancang untuk menghasilkan data yang terstruktur, mudah diakses, dan siap digunakan untuk analisis perbandingan tren suhu dan curah hujan antarkota di Indonesia. Keberhasilan proses perlu dikonfirmasi melalui pengujian pipeline.
