# Analisis Perbandingan Tren Suhu dan Curah Hujan di 5 Kota Besar Indonesia (ETL & Prefect Pipeline)

Proyek ini mengimplementasikan pipeline **ETL (Extract, Transform, Load)** yang diorkestrasi menggunakan **Prefect** untuk mengumpulkan, membersihkan, mengagregasi, dan menjadwalkan pemrosesan data cuaca historis dari lima kota besar di Indonesia (**Jakarta, Bandung, Surabaya, Medan, dan Makassar**).

## 🌐 Sumber Dataset
- **Penyedia Data:** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs)
- **Endpoint:** `https://archive-api.open-meteo.com/v1/archive`
- **Rentang Waktu:** 1 Juni 2026 – 30 November 2026 (Zona Waktu: `Asia/Jakarta`)
- **Variabel yang Diekstrak (Per Jam / Hourly):**
  - `temperature_2m`: Suhu udara pada ketinggian 2 meter (°C)
  - `relative_humidity_2m`: Kelembapan relatif udara (%)
  - `precipitation`: Total akumulasi curah hujan (mm)
  - `wind_speed_10m`: Kecepatan angin pada ketinggian 10 meter (km/jam)
  - `weather_code`: Kode kondisi cuaca standar WMO

## 📁 Struktur Direktori Repository

```text
etl-cuaca-indonesia/
├── data/
│   ├── processed/
│   │   ├── weather_city_summary.csv     # Ringkasan statistik cuaca per kota
│   │   ├── weather_clean.csv            # Data cuaca bersih & terstandarisasi
│   │   ├── weather_daily.csv            # Agregasi data cuaca harian
│   │   └── weather_monthly.csv          # Agregasi data cuaca bulanan
│   └── raw/
│       └── weather_raw.csv              # Data mentah hasil ekstraksi API
├── docs/
│   ├── alur_arsitektur.drawio.png       # Diagram arsitektur sistem
│   └── alur_etl.png                     # Diagram alur pipeline ETL
├── src/
│   ├── Bukti/                           # Screenshot bukti eksekusi flow, log, & retry Prefect
│   ├── flow                             # Konfigurasi/definisi flow orkestrasi
│   ├── flow_logging_retry_error.ipynb   # Pengujian fitur logging, retry, & error handling Prefect
│   ├── flow.ipynb                       # Notebook pengembangan & pengujian orkestrasi ETL
│   ├── flow.py                          # Skrip utama orkestrasi Prefect (@flow, @task, logging, retry)
│   ├── load.ipynb                       # Proses penyimpanan ke data/processed/ & pembuatan agregasi
│   ├── transform.ipynb                  # Proses cleaning, standardisasi, & validasi data
│   └── weather_raw.ipynb                # Proses ekstraksi data dari Open-Meteo API
├── .gitignore                           # Daftar file/folder yang diabaikan Git
├── load.md                              # Dokumentasi detail proses dan skema tahap Load
├── README.md                            # Dokumentasi utama proyek
└── requirements.txt                     # Daftar dependensi library Python