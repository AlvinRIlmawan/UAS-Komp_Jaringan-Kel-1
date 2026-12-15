"""Reader/parser untuk BMKG XML, USGS GeoJSON, GDELT JSON, dan data demo."""
from __future__ import annotations

import hashlib
import json
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from config import (
    BMKG_XML_URL,
    GDELT_API_URL,
    GDELT_MAX_RECORDS,
    HISTORY_DAYS,
    HTTP_TIMEOUT_SECONDS,
    INDONESIA_BOUNDS,
    USGS_API_URL,
    USGS_LIMIT,
)

HEADERS = {"User-Agent": "UNESA-S2-Informatics-ETL-Demo/1.0 (educational project)"}


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _parse_directional_coordinate(value: Any, positive_direction: tuple[str, ...]) -> float | None:
    """Parse koordinat seperti '8.12 LS', '110.4 BT', atau angka desimal."""
    if value is None:
        return None
    raw = _text(value).replace(",", ".")
    match = re.search(r"[-+]?\d+(?:\.\d+)?", raw)
    if not match:
        return None
    number = float(match.group(0))
    upper = raw.upper()
    if any(mark in upper for mark in ("LS", "BB")):
        number = -abs(number)
    elif any(mark in upper for mark in positive_direction):
        number = abs(number)
    return number


def _stable_id(provider: str, *parts: Any) -> str:
    value = "|".join(_text(p) for p in parts)
    return hashlib.sha256(f"{provider}|{value}".encode("utf-8")).hexdigest()[:24]


def fetch_bmkg() -> list[dict]:
    """Ambil feed XML gempa terbaru BMKG dan ubah ke struktur mentah bersama."""
    response = requests.get(BMKG_XML_URL, headers=HEADERS, timeout=HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()
    root = ET.fromstring(response.content)
    records: list[dict] = []

    for node in root.iter():
        if node.tag.lower().split("}")[-1] != "gempa":
            continue
        values = {child.tag.lower().split("}")[-1]: _text(child.text) for child in node.iter() if child is not node}
        if not values:
            continue

        date_time = values.get("datetime")
        if not date_time:
            date_part = values.get("tanggal", "")
            time_part = values.get("jam", "")
            date_time = f"{date_part} {time_part}".strip()
        region = values.get("wilayah") or values.get("region") or "Wilayah tidak diketahui"
        magnitude_raw = values.get("magnitude") or values.get("mag")
        try:
            magnitude = float(re.search(r"\d+(?:\.\d+)?", magnitude_raw or "").group(0))
        except (AttributeError, ValueError):
            magnitude = None
        latitude = _parse_directional_coordinate(values.get("lintang"), ("LU",))
        longitude = _parse_directional_coordinate(values.get("bujur"), ("BT",))

        # BMKG menjadi sumber live/current feed; waktu historis 1 tahun dipenuhi USGS.
        record_id = _stable_id("bmkg", date_time, region, magnitude_raw)
        records.append({
            "provider": "BMKG",
            "source_id": record_id,
            "event_time": date_time,
            "title": f"Gempa bumi {region} (M{magnitude if magnitude is not None else '-'})",
            "description": values.get("potensi") or values.get("dirasakan") or "Informasi gempa dari BMKG.",
            "location": region,
            "latitude": latitude,
            "longitude": longitude,
            "magnitude": magnitude,
            "source_url": BMKG_XML_URL,
            "data_kind": "sensor_event_xml",
            "raw_payload": values,
        })
    return records


def fetch_usgs() -> list[dict]:
    """Ambil katalog gempa Indonesia dari USGS dalam format GeoJSON historis."""
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=HISTORY_DAYS)
    params = {
        "format": "geojson",
        "starttime": start.strftime("%Y-%m-%dT%H:%M:%S"),
        "endtime": end.strftime("%Y-%m-%dT%H:%M:%S"),
        "orderby": "time",
        "limit": USGS_LIMIT,
        **INDONESIA_BOUNDS,
    }
    response = requests.get(USGS_API_URL, params=params, headers=HEADERS, timeout=HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()
    records: list[dict] = []

    for feature in payload.get("features", []):
        properties = feature.get("properties") or {}
        coordinates = (feature.get("geometry") or {}).get("coordinates") or []
        longitude = coordinates[0] if len(coordinates) > 0 else None
        latitude = coordinates[1] if len(coordinates) > 1 else None
        depth = coordinates[2] if len(coordinates) > 2 else None
        epoch_ms = properties.get("time")
        event_time = datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).isoformat() if epoch_ms else None
        event_id = feature.get("id") or properties.get("code") or _stable_id("usgs", properties.get("title"), event_time)
        place = properties.get("place") or "Lokasi tidak diketahui"
        records.append({
            "provider": "USGS",
            "source_id": str(event_id),
            "event_time": event_time,
            "title": properties.get("title") or f"Earthquake - {place}",
            "description": f"Kedalaman: {depth} km; status: {properties.get('status', 'unknown')}",
            "location": place,
            "latitude": latitude,
            "longitude": longitude,
            "magnitude": properties.get("mag"),
            "source_url": properties.get("url") or USGS_API_URL,
            "data_kind": "geospatial_geojson",
            "raw_payload": {"properties": properties, "geometry": feature.get("geometry")},
        })
    return records


def fetch_gdelt() -> list[dict]:
    """Ambil artikel teks terkait bencana dari GDELT DOC API."""
    params = {
        "query": '(earthquake OR gempa OR flood OR banjir OR landslide OR longsor OR volcano OR erupsi OR tsunami) Indonesia',
        "mode": "ArtList",
        "format": "json",
        "maxrecords": min(250, GDELT_MAX_RECORDS),
        "timespan": "3m",
        "sort": "DateDesc",
    }
    response = requests.get(GDELT_API_URL, params=params, headers=HEADERS, timeout=HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()
    records: list[dict] = []

    for article in payload.get("articles", []):
        url = article.get("url") or ""
        title = article.get("title") or "Artikel kebencanaan"
        date_raw = article.get("seendate") or article.get("date")
        event_time = None
        if date_raw:
            try:
                event_time = datetime.strptime(date_raw, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).isoformat()
            except ValueError:
                event_time = date_raw
        records.append({
            "provider": "GDELT",
            "source_id": _stable_id("gdelt", url or title, date_raw),
            "event_time": event_time,
            "title": title,
            "description": "Artikel berita kebencanaan; konten penuh tetap berada pada situs penerbit.",
            "location": "",
            "latitude": None,
            "longitude": None,
            "magnitude": None,
            "source_url": url,
            "data_kind": "news_article_text",
            "raw_payload": {
                "domain": article.get("domain"),
                "sourcecountry": article.get("sourcecountry"),
                "language": article.get("language"),
                "seendate": date_raw,
                "title": title,
                "url": url,
            },
        })
    return records


def demo_records() -> list[dict]:
    """Fixture sintetis untuk demo offline; seluruh data ditandai DEMO."""
    now = datetime.now(timezone.utc)
    t1 = (now - timedelta(hours=1)).isoformat()
    t2 = (now - timedelta(minutes=56)).isoformat()
    t3 = (now - timedelta(minutes=40)).isoformat()
    return [
        {
            "provider": "BMKG-DEMO", "source_id": "demo-bmkg-001", "event_time": t1,
            "title": "Gempa bumi M4.9 wilayah Pacitan Jawa Timur",
            "description": "Data simulasi BMKG; tidak merepresentasikan kejadian nyata.",
            "location": "Pacitan, Jawa Timur", "latitude": -8.20, "longitude": 111.10,
            "magnitude": 4.9, "source_url": "https://www.bmkg.go.id/", "data_kind": "sensor_event_xml",
            "raw_payload": {"demo": True, "provider_format": "XML-like parsed record"},
        },
        {
            "provider": "USGS-DEMO", "source_id": "demo-usgs-001", "event_time": t2,
            "title": "M 4.8 earthquake near Pacitan, East Java",
            "description": "Data simulasi katalog geospasial; bukan catatan USGS aktual.",
            "location": "Pacitan, East Java", "latitude": -8.18, "longitude": 111.12,
            "magnitude": 4.8, "source_url": "https://earthquake.usgs.gov/", "data_kind": "geospatial_geojson",
            "raw_payload": {"demo": True, "provider_format": "GeoJSON-like feature"},
        },
        {
            "provider": "GDELT-DEMO", "source_id": "demo-gdelt-001", "event_time": t3,
            "title": "Earthquake reported near Pacitan in East Java",
            "description": "Contoh teks berita untuk pengujian klasifikasi dan grouping.",
            "location": "Pacitan, Jawa Timur", "latitude": None, "longitude": None,
            "magnitude": None, "source_url": "https://example.org/demo-news", "data_kind": "news_article_text",
            "raw_payload": {"demo": True, "provider_format": "news article JSON"},
        },
        {
            "provider": "GDELT-DEMO", "source_id": "demo-gdelt-002", "event_time": t1,
            "title": "Banjir terjadi di wilayah Semarang setelah hujan lebat",
            "description": "Contoh artikel banjir untuk kategori kejadian berbeda.",
            "location": "Semarang, Jawa Tengah", "latitude": None, "longitude": None,
            "magnitude": None, "source_url": "https://example.org/demo-flood", "data_kind": "news_article_text",
            "raw_payload": {"demo": True, "provider_format": "news article JSON"},
        },
    ]


def extract(provider: str) -> list[dict]:
    provider = provider.lower().strip()
    if provider == "bmkg":
        return fetch_bmkg()
    if provider == "usgs":
        return fetch_usgs()
    if provider == "gdelt":
        return fetch_gdelt()
    if provider == "demo":
        return demo_records()
    raise ValueError(f"Provider tidak dikenal: {provider}. Pilih bmkg, usgs, gdelt, atau demo.")
