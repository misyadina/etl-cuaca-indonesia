from datetime import datetime
from pathlib import Path
import time

import numpy as np
import pandas as pd
import requests
from prefect import flow, task

BASE_DIR = Path.cwd()
if BASE_DIR.name == "src":
    BASE_DIR = BASE_DIR.parent

RAW_PATH = BASE_DIR / "data" / "raw" / "weather_raw.csv"
PROCESSED_DIR = BASE_DIR / "data" / "processed"

API_URL = "https://archive-api.open-meteo.com/v1/archive"

DEFAULT_CITIES = {
    "Jakarta": {"latitude": -6.2088, "longitude": 106.8456},
    "Bandung": {"latitude": -6.9175, "longitude": 107.6191},
    "Surabaya": {"latitude": -7.2575, "longitude": 112.7521},
    "Medan": {"latitude": 3.5952, "longitude": 98.6722},
    "Makassar": {"latitude": -5.1477, "longitude": 119.4327},
}

HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
]


@task(name="extract-weather-data")
def extract_task(
    cities: dict,
    start_date: str,
    end_date: str,
    timezone: str = "Asia/Jakarta",
    skip_extract: bool = False,
    raw_path: Path = RAW_PATH,
) -> pd.DataFrame:
    raw_path = Path(raw_path)

    if skip_extract:
        return pd.read_csv(raw_path)

    all_dfs = []
    for city, coords in cities.items():
        params = {
            "latitude": coords["latitude"],
            "longitude": coords["longitude"],
            "start_date": start_date,
            "end_date": end_date,
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": timezone,
        }
        response = requests.get(API_URL, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()

        df_city = pd.DataFrame(data["hourly"])
        df_city["city"] = city
        df_city["extracted_at"] = datetime.now().isoformat()
        all_dfs.append(df_city)
        time.sleep(1)  # jeda agar tidak membebani API

    df_raw = pd.concat(all_dfs, ignore_index=True)

    raw_path.parent.mkdir(parents=True, exist_ok=True)
    df_raw.to_csv(raw_path, index=False)
    return df_raw


VALID_WEATHER_CODES = [
    0, 1, 2, 3, 45, 48, 51, 53, 55, 56, 57, 61, 63, 65, 66, 67,
    71, 73, 75, 77, 80, 81, 82, 85, 86, 95, 96, 99,
]

WEATHER_MAPPING = {
    0: "Clear sky", 1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
    45: "Fog", 48: "Rime fog",
    51: "Light drizzle", 53: "Moderate drizzle", 55: "Dense drizzle",
    56: "Light freezing drizzle", 57: "Dense freezing drizzle",
    61: "Slight rain", 63: "Moderate rain", 65: "Heavy rain",
    66: "Light freezing rain", 67: "Heavy freezing rain",
    71: "Slight snowfall", 73: "Moderate snowfall", 75: "Heavy snowfall",
    77: "Snow grains",
    80: "Slight rain showers", 81: "Moderate rain showers", 82: "Violent rain showers",
    85: "Slight snow showers", 86: "Heavy snow showers",
    95: "Thunderstorm", 96: "Thunderstorm with slight hail",
    99: "Thunderstorm with heavy hail",
}

NUMERIC_RAW_COLUMNS = [
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "weather_code",
]

FINAL_COLUMNS = [
    "city", "time", "date", "year", "month", "day", "hour", "day_of_week",
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "weather_code", "weather_condition",
    "is_raining", "extracted_at",
]


@task(name="transform-weather-data")
def transform_task(df_raw: pd.DataFrame) -> pd.DataFrame:
    df = df_raw.copy()

    # Standardisasi nama kolom
    df.columns = df.columns.str.strip().str.lower().str.replace(" ", "_")

    # Konversi tipe data
    df["time"] = pd.to_datetime(df["time"], errors="coerce")
    df["extracted_at"] = pd.to_datetime(df["extracted_at"], errors="coerce")
    for col in NUMERIC_RAW_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Standardisasi nama kota
    df["city"] = df["city"].str.strip().str.title()

    # Hapus duplikat dan baris tanpa kunci (city, time)
    df = df.drop_duplicates(subset=["city", "time"])
    df = df.dropna(subset=["city", "time"])

    # Validasi nilai: baris di luar rentang valid dibuang
    valid = (
        df["relative_humidity_2m"].between(0, 100)
        & (df["precipitation"] >= 0)
        & (df["wind_speed_10m"] >= 0)
        & df["weather_code"].isin(VALID_WEATHER_CODES)
    )
    df = df[valid | df[["relative_humidity_2m", "precipitation",
                        "wind_speed_10m", "weather_code"]].isna().any(axis=1)]

    # Missing value pada kolom numerik diisi interpolasi per kota,
    # sisanya dibuang agar lolos validasi tahap Load
    df = df.sort_values(["city", "time"]).reset_index(drop=True)
    for col in ["temperature_2m", "relative_humidity_2m",
                "precipitation", "wind_speed_10m"]:
        df[col] = df.groupby("city")[col].transform(
            lambda s: s.interpolate(limit_direction="both")
        )
    df = df.dropna(subset=NUMERIC_RAW_COLUMNS).reset_index(drop=True)

    # Kolom turunan
    df["date"] = df["time"].dt.date
    df["year"] = df["time"].dt.year
    df["month"] = df["time"].dt.month
    df["day"] = df["time"].dt.day
    df["hour"] = df["time"].dt.hour
    df["day_of_week"] = df["time"].dt.day_name()
    df["weather_condition"] = df["weather_code"].map(WEATHER_MAPPING)
    df["is_raining"] = df["precipitation"].gt(0).astype(int)

    return df[FINAL_COLUMNS]


REQUIRED_COLUMNS = [
    "city", "time", "date", "year", "month",
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "is_raining",
]
NUMERIC_COLUMNS = [
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "is_raining",
]


def validate_output(df):
    if df.empty:
        raise ValueError("Data hasil transform kosong.")
    missing_columns = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_columns:
        raise ValueError(f"Kolom tidak ditemukan: {missing_columns}")
    if df[REQUIRED_COLUMNS].isnull().any().any():
        raise ValueError("Masih terdapat missing value pada data.")
    if df.duplicated(subset=["city", "time"]).any():
        raise ValueError("Masih terdapat duplikat kota dan waktu.")
    if not np.isfinite(df[NUMERIC_COLUMNS].to_numpy(dtype=float)).all():
        raise ValueError("Terdapat nilai numerik tidak valid.")
    if not df["relative_humidity_2m"].between(0, 100).all():
        raise ValueError("Nilai kelembapan tidak valid.")
    if (df["precipitation"] < 0).any():
        raise ValueError("Curah hujan tidak boleh negatif.")
    if (df["wind_speed_10m"] < 0).any():
        raise ValueError("Kecepatan angin tidak boleh negatif.")
    if not df["is_raining"].isin([0, 1]).all():
        raise ValueError("Indikator hujan tidak valid.")
    if not (df["is_raining"] == df["precipitation"].gt(0).astype(int)).all():
        raise ValueError("Indikator hujan tidak sesuai dengan curah hujan.")


def aggregate_weather(df, group_columns):
    return df.groupby(group_columns, as_index=False).agg(
        avg_temperature=("temperature_2m", "mean"),
        min_temperature=("temperature_2m", "min"),
        max_temperature=("temperature_2m", "max"),
        avg_humidity=("relative_humidity_2m", "mean"),
        total_precipitation=("precipitation", "sum"),
        avg_wind_speed=("wind_speed_10m", "mean"),
        total_rainy_hours=("is_raining", "sum"),
        total_records=("temperature_2m", "size"),
    )


def validate_aggregation(df, aggregated):
    if aggregated["total_records"].sum() != len(df):
        raise ValueError("Jumlah data hasil agregasi tidak sesuai.")
    if not np.isclose(df["precipitation"].sum(), aggregated["total_precipitation"].sum()):
        raise ValueError("Total curah hujan hasil agregasi tidak sesuai.")
    if aggregated["total_rainy_hours"].sum() != df["is_raining"].sum():
        raise ValueError("Jumlah jam hujan hasil agregasi tidak sesuai.")
    if set(df["city"]) != set(aggregated["city"]):
        raise ValueError("Terdapat kota yang hilang setelah agregasi.")


@task(name="load-weather-data")
def load_task(df_clean: pd.DataFrame, output_dir: Path = PROCESSED_DIR) -> dict:
    df = df_clean.copy()
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    df["time"] = pd.to_datetime(df["time"], errors="raise")
    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="raise")
    df["date"] = df["time"].dt.date
    df["year"] = df["time"].dt.year
    df["month"] = df["time"].dt.month

    validate_output(df)
    df = df.sort_values(["city", "time"]).reset_index(drop=True)

    daily = aggregate_weather(df, ["city", "date"])
    monthly = aggregate_weather(df, ["city", "year", "month"])
    city_summary = aggregate_weather(df, ["city"])
    for result in (daily, monthly, city_summary):
        validate_aggregation(df, result)

    outputs = {
        "weather_clean.csv": df,
        "weather_daily.csv": daily,
        "weather_monthly.csv": monthly,
        "weather_city_summary.csv": city_summary,
    }

    saved_files = {}
    for filename, data in outputs.items():
        path = output_dir / filename
        data.to_csv(path, index=False)

        saved = pd.read_csv(path)
        if len(saved) != len(data) or list(saved.columns) != list(data.columns):
            raise ValueError(f"File {filename} tidak sesuai setelah disimpan.")
        saved_files[filename] = str(path)

    return saved_files


@flow(name="etl-cuaca-indonesia", log_prints=True)
def weather_etl_flow(
    cities: dict = DEFAULT_CITIES,
    start_date: str = "2026-06-01",
    end_date: str = "2026-11-30",
    timezone: str = "Asia/Jakarta",
    skip_extract: bool = False,
):
    # Dependency: tiap task menunggu hasil task sebelumnya
    raw = extract_task.submit(cities, start_date, end_date, timezone, skip_extract)
    clean = transform_task.submit(raw)
    saved = load_task.submit(clean)

    saved_files = saved.result()
    print(f"ETL selesai. {len(saved_files)} file tersimpan:")
    for name, path in saved_files.items():
        print(f" - {name}: {path}")
    return saved_files


if __name__ == "__main__":
    # Deployment & Scheduling menggunakan .serve()
    weather_etl_flow.serve(
        name="etl-cuaca-harian",
        cron="0 7 * * *",  # Berjalan otomatis setiap hari pukul 07:00
        parameters={
            "cities": DEFAULT_CITIES,
            "start_date": "2026-06-01",
            "end_date": "2026-11-30",
            "timezone": "Asia/Jakarta",
            "skip_extract": False,
        },
        tags=["etl", "cuaca", "production"],
    )
