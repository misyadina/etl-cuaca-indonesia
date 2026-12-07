# Analisis Perbandingan Tren Suhu dan Curah Hujan di 5 Kota Besar Indonesia (ETL & Prefect Pipeline)

Proyek ini mengimplementasikan pipeline **ETL (Extract, Transform, Load)** yang diorkestrasi menggunakan **Prefect** untuk mengumpulkan, membersihkan, mengagregasi, dan menjadwalkan pemrosesan data cuaca historis dari lima kota besar di Indonesia (Jakarta, Bandung, Surabaya, Medan, dan Makassar).

## 📊 Sumber Dataset
* **Penyedia Data:** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs)
* **Endpoint:** `https://archive-api.open-meteo.com/v1/archive`
* **Rentang Waktu:** 1 Juni 2026 – 30 November 2026 (Zona Waktu: `Asia/Jakarta`)
* **Variabel yang Diekstrak (Per Jam / Hourly):**
  * `temperature_2m`: Suhu udara pada ketinggian 2 meter (°C)
  * `relative_humidity_2m`: Kelembapan relatif udara (%)
  * `precipitation`: Total akumulasi curah hujan (mm)
  * `wind_speed_10m`: Kecepatan angin pada ketinggian 10 meter (km/jam)
  * `weather_code`: Kode kondisi cuaca standar WMO

## 📁 Struktur Direktori Repository

```text
etl-cuaca-indonesia/
├── data/
│   ├── raw/                  # Data mentah hasil ekstraksi API (weather_raw.csv)
│   └── processed/            # Data bersih & tabel agregasi hasil transformasi
├── docs/
│   └── alur_etl.png          # Diagram arsitektur dan alur pipeline ETL
├── src/
│   ├── extract.py            # Tugas Anggota 1: Ekstraksi data dari Open-Meteo API
│   ├── transform.py          # Tugas Anggota 2: Cleaning, standardisasi, & validasi data
│   ├── load.py               # Tugas Anggota 3: Simpan ke data/processed/ & agregasi
│   └── flow.py               # Tugas Anggota 4 & 5: Orkestrasi Prefect (@flow, @task, logging, retry)
├── .gitignore                # Daftar file/folder yang diabaikan Git
├── prefect.yaml              # Tugas Anggota 6: Konfigurasi deployment & scheduling Prefect
├── requirements.txt          # Daftar dependensi library Python
└── README.md                 # Dokumentasi utama proyek