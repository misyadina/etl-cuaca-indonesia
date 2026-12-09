from datetime import datetime
import logging
from pathlib import Path
import time

import numpy as np
import pandas as pd
import requests
from prefect import flow, get_run_logger, task

BASE_DIR = Path.cwd()
if BASE_DIR.name == "src":
    BASE_DIR = BASE_DIR.parent

RAW_PATH = BASE_DIR / "data" / "raw" / "weather_raw.csv"
PROCESSED_DIR = BASE_DIR / "data" / "processed"
LOG_PATH = BASE_DIR / "logs" / "etl_weather.log"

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


class ExtractionError(RuntimeError):
    """Galat saat mengambil atau mem-parsing data dari API / file raw."""


class TransformationError(ValueError):
    """Galat saat membersihkan atau membentuk fitur data."""


class DataValidationError(ValueError):
    """Galat saat data melanggar aturan kualitas atau konsistensi agregasi."""


def get_pipeline_logger(log_path: Path = LOG_PATH) -> logging.Logger:
    logger = logging.getLogger("etl-cuaca-indonesia")
    logger.setLevel(logging.INFO)
    log_path = Path(log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    resolved = str(log_path.resolve())
    has_file_handler = any(
        isinstance(h, logging.FileHandler) and getattr(h, "baseFilename", None) == resolved
        for h in logger.handlers
    )
    if not has_file_handler:
        fh = logging.FileHandler(log_path, encoding="utf-8")
        fh.setLevel(logging.INFO)
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        fh.setFormatter(formatter)
        logger.addHandler(fh)
    return logger


def log_both(message: str, level: str = "info", log_path: Path = LOG_PATH) -> None:
    file_logger = get_pipeline_logger(log_path)
    getattr(file_logger, level)(message)
    try:
        prefect_logger = get_run_logger()
        getattr(prefect_logger, level)(message)
    except Exception:
        pass


@task(name="extract-weather-data", retries=3, retry_delay_seconds=5)
def extract_task(
    cities: dict,
    start_date: str,
    end_date: str,
    timezone: str = "Asia/Jakarta",
    skip_extract: bool = False,
    raw_path: Path = RAW_PATH,
    timeout: int = 30,
    log_path: Path = LOG_PATH,
) -> pd.DataFrame:
    raw_path = Path(raw_path)

    if skip_extract:
        log_both(f"[EXTRACT] skip_extract=True. Membaca cache lokal dari {raw_path}.", log_path=log_path)
        if not raw_path.exists():
            raise ExtractionError(f"File raw tidak ditemukan saat skip_extract=True: {raw_path}")
        try:
            df_cached = pd.read_csv(raw_path)
            if df_cached.empty:
                raise ExtractionError(f"File raw kosong: {raw_path}")
            log_both(f"[EXTRACT] Berhasil memuat {len(df_cached)} baris dari cache lokal.", log_path=log_path)
            return df_cached
        except ExtractionError:
            raise
        except Exception as exc:
            log_both(f"[EXTRACT] Gagal membaca cache lokal {raw_path}: {exc}", level="error", log_path=log_path)
            raise ExtractionError(f"Gagal membaca file raw {raw_path}: {exc}") from exc

    if not cities:
        raise ExtractionError("Daftar kota (cities) kosong.")

    log_both(
        f"[EXTRACT] Memulai ekstraksi {len(cities)} kota ({list(cities.keys())}) "
        f"rentang {start_date} s/d {end_date} ({timezone}).",
        log_path=log_path,
    )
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
        try:
            response = requests.get(API_URL, params=params, timeout=timeout)
            status_code = response.status_code
            response.raise_for_status()
            payload = response.json()

            if "hourly" not in payload or not isinstance(payload["hourly"], dict):
                raise ExtractionError(f"Struktur respons API tidak valid untuk kota {city}.")

            df_city = pd.DataFrame(payload["hourly"])
            if df_city.empty:
                raise ExtractionError(f"Data hourly kosong untuk kota {city}.")

            df_city["city"] = city
            df_city["extracted_at"] = datetime.now().isoformat()
            all_dfs.append(df_city)
            log_both(
                f"[EXTRACT] Kota {city}: {len(df_city)} baris berhasil diambil (HTTP {status_code}).",
                log_path=log_path,
            )
            time.sleep(1)
        except requests.exceptions.Timeout as exc:
            log_both(f"[EXTRACT] Timeout ({timeout}s) pada kota {city}: {exc}", level="warning", log_path=log_path)
            raise ExtractionError(f"Timeout API untuk kota {city}") from exc
        except requests.exceptions.HTTPError as exc:
            code = exc.response.status_code if exc.response is not None else "unknown"
            log_both(f"[EXTRACT] HTTP error ({code}) pada kota {city}: {exc}", level="error", log_path=log_path)
            raise ExtractionError(f"HTTP error {code} untuk kota {city}") from exc
        except requests.exceptions.RequestException as exc:
            log_both(f"[EXTRACT] Galat koneksi jaringan pada kota {city}: {exc}", level="warning", log_path=log_path)
            raise ExtractionError(f"Galat jaringan untuk kota {city}") from exc
        except ExtractionError:
            raise
        except Exception as exc:
            log_both(f"[EXTRACT] Galat tak terduga pada kota {city}: {exc}", level="error", log_path=log_path)
            raise ExtractionError(f"Gagal memproses respons API untuk kota {city}: {exc}") from exc

    df_raw = pd.concat(all_dfs, ignore_index=True)
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    df_raw.to_csv(raw_path, index=False)
    log_both(f"[EXTRACT] Selesai. Total {len(df_raw)} baris tersimpan ke {raw_path}.", log_path=log_path)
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


@task(name="transform-weather-data", retries=1, retry_delay_seconds=2)
def transform_task(df_raw: pd.DataFrame, log_path: Path = LOG_PATH) -> pd.DataFrame:
    if df_raw is None or df_raw.empty:
        raise TransformationError("Data input transform kosong atau None.")

    initial_rows = len(df_raw)
    log_both(f"[TRANSFORM] Memulai transformasi {initial_rows} baris data mentah.", log_path=log_path)

    try:
        df = df_raw.copy()
        df.columns = df.columns.str.strip().str.lower().str.replace(" ", "_")
        df["time"] = pd.to_datetime(df["time"], errors="coerce")
        df["extracted_at"] = pd.to_datetime(df["extracted_at"], errors="coerce")
        for col in NUMERIC_RAW_COLUMNS:
            if col not in df.columns:
                raise TransformationError(f"Kolom mentah wajib {col} tidak ada.")
            df[col] = pd.to_numeric(df[col], errors="coerce")

        df["city"] = df["city"].astype(str).str.strip().str.title()
        before_dedup = len(df)
        df = df.drop_duplicates(subset=["city", "time"]).dropna(subset=["city", "time"])
        removed_dups = before_dedup - len(df)

        valid = (
            df["relative_humidity_2m"].between(0, 100)
            & (df["precipitation"] >= 0)
            & (df["wind_speed_10m"] >= 0)
            & df["weather_code"].isin(VALID_WEATHER_CODES)
        )
        keep_mask = valid | df[["relative_humidity_2m", "precipitation", "wind_speed_10m", "weather_code"]].isna().any(axis=1)
        out_of_range = int((~keep_mask).sum())
        df = df[keep_mask]

        df = df.sort_values(["city", "time"]).reset_index(drop=True)
        for col in ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]:
            df[col] = df.groupby("city")[col].transform(lambda s: s.interpolate(limit_direction="both"))

        before_drop = len(df)
        df = df.dropna(subset=NUMERIC_RAW_COLUMNS).reset_index(drop=True)
        dropped_na = before_drop - len(df)

        df["date"] = df["time"].dt.date
        df["year"] = df["time"].dt.year
        df["month"] = df["time"].dt.month
        df["day"] = df["time"].dt.day
        df["hour"] = df["time"].dt.hour
        df["day_of_week"] = df["time"].dt.day_name()
        df["weather_condition"] = df["weather_code"].map(WEATHER_MAPPING)
        df["is_raining"] = df["precipitation"].gt(0).astype(int)

        if df.empty:
            raise TransformationError("Seluruh baris terbuang setelah pembersihan.")

        log_both(
            f"[TRANSFORM] Selesai: {initial_rows} -> {len(df)} baris | "
            f"duplikat/kunci kosong={removed_dups}, luar rentang={out_of_range}, NaN tersisa={dropped_na}.",
            log_path=log_path,
        )
        return df[FINAL_COLUMNS]
    except TransformationError:
        raise
    except Exception as exc:
        log_both(f"[TRANSFORM] Galat saat transformasi: {exc}", level="error", log_path=log_path)
        raise TransformationError(f"Galat transformasi data: {exc}") from exc


REQUIRED_COLUMNS = [
    "city", "time", "date", "year", "month",
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "is_raining",
]
NUMERIC_COLUMNS = [
    "temperature_2m", "relative_humidity_2m", "precipitation",
    "wind_speed_10m", "is_raining",
]


def validate_output(df: pd.DataFrame) -> None:
    if df.empty:
        raise DataValidationError("Data hasil transform kosong.")
    missing_columns = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_columns:
        raise DataValidationError(f"Kolom tidak ditemukan: {missing_columns}")
    if df[REQUIRED_COLUMNS].isnull().any().any():
        null_cols = df[REQUIRED_COLUMNS].columns[df[REQUIRED_COLUMNS].isnull().any()].tolist()
        raise DataValidationError(f"Masih terdapat missing value pada kolom: {null_cols}")
    if df.duplicated(subset=["city", "time"]).any():
        raise DataValidationError("Masih terdapat duplikat kota dan waktu.")
    if not np.isfinite(df[NUMERIC_COLUMNS].to_numpy(dtype=float)).all():
        raise DataValidationError("Terdapat nilai numerik tidak valid.")
    if not df["relative_humidity_2m"].between(0, 100).all():
        raise DataValidationError("Nilai kelembapan tidak valid (di luar 0..100).")
    if (df["precipitation"] < 0).any():
        raise DataValidationError("Curah hujan tidak boleh negatif.")
    if (df["wind_speed_10m"] < 0).any():
        raise DataValidationError("Kecepatan angin tidak boleh negatif.")
    if not df["is_raining"].isin([0, 1]).all():
        raise DataValidationError("Indikator hujan tidak valid.")
    if not (df["is_raining"] == df["precipitation"].gt(0).astype(int)).all():
        raise DataValidationError("Indikator hujan tidak sesuai dengan curah hujan.")


def aggregate_weather(df: pd.DataFrame, group_columns: list) -> pd.DataFrame:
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


def validate_aggregation(df: pd.DataFrame, aggregated: pd.DataFrame) -> None:
    if aggregated["total_records"].sum() != len(df):
        raise DataValidationError("Jumlah data hasil agregasi tidak sesuai.")
    if not np.isclose(df["precipitation"].sum(), aggregated["total_precipitation"].sum()):
        raise DataValidationError("Total curah hujan hasil agregasi tidak sesuai.")
    if aggregated["total_rainy_hours"].sum() != df["is_raining"].sum():
        raise DataValidationError("Jumlah jam hujan hasil agregasi tidak sesuai.")
    if set(df["city"]) != set(aggregated["city"]):
        raise DataValidationError("Terdapat kota yang hilang setelah agregasi.")


@task(name="load-weather-data", retries=1, retry_delay_seconds=3)
def load_task(df_clean: pd.DataFrame, output_dir: Path = PROCESSED_DIR, log_path: Path = LOG_PATH) -> dict:
    output_dir = Path(output_dir)
    log_both(f"[LOAD] Memulai validasi, agregasi, dan simpan ke {output_dir}.", log_path=log_path)
    try:
        df = df_clean.copy()
        output_dir.mkdir(parents=True, exist_ok=True)
        df["time"] = pd.to_datetime(df["time"], errors="raise")
        for col in NUMERIC_COLUMNS:
            df[col] = pd.to_numeric(df[col], errors="raise")
        df["date"] = df["time"].dt.date
        df["year"] = df["time"].dt.year
        df["month"] = df["time"].dt.month

        validate_output(df)
        log_both("[LOAD] Validasi kualitas data berhasil.", log_path=log_path)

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
                raise DataValidationError(f"File {filename} tidak sesuai setelah disimpan.")
            saved_files[filename] = str(path)
            log_both(f"[LOAD] Tersimpan {filename} ({len(saved)} baris).", log_path=log_path)
        return saved_files
    except DataValidationError as exc:
        log_both(f"[LOAD] Validasi gagal: {exc}", level="error", log_path=log_path)
        raise
    except Exception as exc:
        log_both(f"[LOAD] Galat saat load: {exc}", level="error", log_path=log_path)
        raise RuntimeError(f"Gagal pada tahap load: {exc}") from exc


@flow(name="etl-cuaca-indonesia", log_prints=True)
def weather_etl_flow(
    cities: dict = DEFAULT_CITIES,
    start_date: str = "2026-06-01",
    end_date: str = "2026-11-30",
    timezone: str = "Asia/Jakarta",
    skip_extract: bool = False,
    raw_path: Path = RAW_PATH,
    output_dir: Path = PROCESSED_DIR,
    log_path: Path = LOG_PATH,
):
    start_ts = time.perf_counter()
    log_both(f"=== FLOW START: etl-cuaca-indonesia (skip_extract={skip_extract}) ===", log_path=log_path)
    try:
        raw = extract_task.submit(cities, start_date, end_date, timezone, skip_extract, raw_path, 30, log_path)
        clean = transform_task.submit(raw, log_path)
        saved = load_task.submit(clean, output_dir, log_path)
        saved_files = saved.result()
        elapsed = time.perf_counter() - start_ts
        log_both(f"=== FLOW SUCCESS dalam {elapsed:.2f}s ===", log_path=log_path)
        print(f"ETL selesai. {len(saved_files)} file tersimpan:")
        for name, path in saved_files.items():
            print(f" - {name}: {path}")
        return saved_files
    except Exception as exc:
        elapsed = time.perf_counter() - start_ts
        log_both(
            f"=== FLOW FAILED setelah {elapsed:.2f}s | {type(exc).__name__}: {exc} ===",
            level="critical",
            log_path=log_path,
        )
        raise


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
