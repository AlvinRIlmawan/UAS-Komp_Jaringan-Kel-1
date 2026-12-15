"""Konfigurasi aplikasi ETL Aggregator Kebencanaan Indonesia."""
from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)

DATABASE_PATH = os.getenv("DATABASE_PATH", str(DATA_DIR / "disaster_aggregator.db"))
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672//")

# Sumber data publik. Atribusi BMKG wajib ditampilkan ketika datanya digunakan.
BMKG_XML_URL = os.getenv("BMKG_XML_URL", "https://www.bmkg.go.id/publik/xml/gempa")
USGS_API_URL = os.getenv(
    "USGS_API_URL", "https://earthquake.usgs.gov/fdsnws/event/1/query"
)
GDELT_API_URL = os.getenv(
    "GDELT_API_URL", "https://api.gdeltproject.org/api/v2/doc/doc"
)

# Dataset historis USGS menggunakan rentang 365 hari (dapat diubah via environment).
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "365"))
USGS_LIMIT = int(os.getenv("USGS_LIMIT", "2000"))
GDELT_MAX_RECORDS = int(os.getenv("GDELT_MAX_RECORDS", "100"))
HTTP_TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "30"))

# Interval Celery Beat (menit). USGS tidak perlu ditarik sesering BMKG.
BMKG_INTERVAL_MINUTES = int(os.getenv("BMKG_INTERVAL_MINUTES", "15"))
GDELT_INTERVAL_MINUTES = int(os.getenv("GDELT_INTERVAL_MINUTES", "30"))

# Batas wilayah Indonesia untuk query USGS.
INDONESIA_BOUNDS = {
    "minlatitude": -11.0,
    "maxlatitude": 6.5,
    "minlongitude": 94.0,
    "maxlongitude": 142.0,
}

APP_NAME = "Disaster Data Aggregator ETL"
