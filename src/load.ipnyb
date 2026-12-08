
from pathlib import Path

import pandas as pd
import numpy as np


# Lokasi penyimpanan hasil Load
BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = BASE_DIR / "data" / "processed"

REQUIRED_COLUMNS = [
    "city",
    "time",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]

NUMERIC_COLUMNS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]


# 1. Validasi kualitas data
def validate_output(df):
    if df.empty:
        raise ValueError("Data hasil transform kosong.")

    missing_columns = [
        col for col in REQUIRED_COLUMNS
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Kolom tidak ditemukan: {missing_columns}"
        )

    if df[REQUIRED_COLUMNS].isnull().any().any():
        raise ValueError(
            "Masih terdapat missing value pada kolom wajib."
        )

    if df.duplicated(subset=["city", "time"]).any():
        raise ValueError(
            "Masih terdapat data duplikat kota dan waktu."
        )

    if not np.isfinite(df[NUMERIC_COLUMNS].to_numpy()).all():
        raise ValueError("Terdapat nilai numerik tidak valid.")

    if not df["relative_humidity_2m"].between(0, 100).all():
        raise ValueError("Nilai kelembapan tidak valid.")

    if (df["precipitation"] < 0).any():
        raise ValueError("Curah hujan tidak boleh negatif.")

    if (df["wind_speed_10m"] < 0).any():
        raise ValueError("Kecepatan angin tidak boleh negatif.")

    print("Validasi kualitas data berhasil.")


# 2. Fungsi agregasi statistik
def aggregate_weather(df, group_columns):
    return (
        df.groupby(group_columns, as_index=False)
        .agg(
            avg_temperature=("temperature_2m", "mean"),
            min_temperature=("temperature_2m", "min"),
            max_temperature=("temperature_2m", "max"),
            avg_humidity=("relative_humidity_2m", "mean"),
            total_precipitation=("precipitation", "sum"),
            avg_wind_speed=("wind_speed_10m", "mean"),
            total_records=("temperature_2m", "size"),
        )
    )


# 3. Agregasi harian
def aggregate_daily(df):
    data = df.copy()
    data["date"] = data["time"].dt.strftime("%Y-%m-%d")

    return aggregate_weather(data, ["city", "date"])


# 4. Agregasi bulanan
def aggregate_monthly(df):
    data = df.copy()
    data["month"] = data["time"].dt.strftime("%Y-%m")

    return aggregate_weather(data, ["city", "month"])


# 5. Agregasi berdasarkan kota
def aggregate_by_city(df):
    return aggregate_weather(df, ["city"])


# 6. Pengecekan konsistensi agregasi
def validate_aggregation(df, aggregated):
    if aggregated["total_records"].sum() != len(df):
        raise ValueError(
            "Jumlah data hasil agregasi tidak sesuai."
        )

    if not np.isclose(
        df["precipitation"].sum(),
        aggregated["total_precipitation"].sum()
    ):
        raise ValueError(
            "Total curah hujan hasil agregasi tidak sesuai."
        )

    if set(df["city"]) != set(aggregated["city"]):
        raise ValueError(
            "Terdapat kota yang hilang setelah agregasi."
        )


# 7. Proses utama Load
def load_data(df, output_dir=OUTPUT_DIR):
    df = df.copy()

    # Membuat folder output jika belum tersedia
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Memastikan tipe data sesuai
    for col in REQUIRED_COLUMNS:
        if col not in df.columns:
            raise ValueError(f"Kolom {col} tidak ditemukan.")

    df["time"] = pd.to_datetime(df["time"], errors="raise")

    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="raise")

    # Validasi data hasil transform
    validate_output(df)

    # Membuat tabel agregasi
    daily = aggregate_daily(df)
    monthly = aggregate_monthly(df)
    city_summary = aggregate_by_city(df)

    # Memeriksa kualitas hasil agregasi
    for result in [daily, monthly, city_summary]:
        validate_aggregation(df, result)

    # Menentukan file output
    outputs = {
        "weather_clean.csv": df,
        "weather_daily.csv": daily,
        "weather_monthly.csv": monthly,
        "weather_city_summary.csv": city_summary,
    }

    saved_files = {}

    # Menyimpan dan memeriksa kembali file CSV
    for filename, data in outputs.items():
        file_path = output_dir / filename
        data.to_csv(file_path, index=False)

        saved_data = pd.read_csv(file_path)

        if len(saved_data) != len(data):
            raise ValueError(
                f"Jumlah baris file {filename} tidak sesuai."
            )

        saved_files[filename] = str(file_path)

        print(
            f"Berhasil menyimpan {filename}: "
            f"{len(data)} baris."
        )

    print("\nProses Load dan agregasi berhasil.")
    print(f"Jumlah data bersih: {len(df)}")
    print(f"Jumlah kota: {df['city'].nunique()}")
    print(f"Lokasi output: {output_dir}")

    return saved_files
