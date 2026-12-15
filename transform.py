"""Preprocessor: standarisasi, NLP sederhana, klasifikasi, dan entity matching helpers."""
from __future__ import annotations

import re
from collections import Counter
from datetime import datetime, timezone
from difflib import SequenceMatcher
from typing import Any

STOPWORDS = {
    "dan", "di", "ke", "dari", "yang", "untuk", "pada", "dengan", "atau", "setelah",
    "terjadi", "wilayah", "near", "after", "the", "a", "an", "of", "in", "on", "to",
    "by", "is", "was", "were", "reported", "update", "berita", "news", "indonesia",
}
CATEGORY_TERMS = {
    "earthquake": {"gempa", "earthquake", "quake", "seismic", "gempabumi"},
    "flood": {"banjir", "flood", "flooding", "inundation"},
    "landslide": {"longsor", "landslide", "tanahgerak"},
    "volcano": {"erupsi", "eruption", "volcano", "gunungapi", "vulkanik"},
    "tsunami": {"tsunami"},
    "storm": {"badai", "storm", "cyclone", "hurricane", "putingbeliung"},
}
# Gazetteer mini untuk membantu menghubungkan artikel tekstual dan kejadian geospasial.
GAZETTEER = [
    "pacitan", "semarang", "surabaya", "yogyakarta", "jogja", "bandung", "jakarta",
    "malang", "banyuwangi", "cianjur", "garut", "padang", "bengkulu", "manado",
    "makassar", "jayapura", "ambon", "kupang", "denpasar", "lombok", "merapi", "sinabung",
]


def clean_text(value: Any) -> str:
    text = "" if value is None else str(value)
    text = text.lower()
    text = re.sub(r"https?://\S+", " ", text)
    text = re.sub(r"[^\w\s.-]", " ", text, flags=re.UNICODE)
    return re.sub(r"\s+", " ", text).strip()


def tokenize(text: str) -> list[str]:
    return [token for token in re.findall(r"[a-zA-ZÀ-ÿ0-9]+", text.lower()) if len(token) > 2 and token not in STOPWORDS]


def classify_category(text: str) -> str:
    tokens = set(tokenize(clean_text(text)))
    scores = {category: len(tokens.intersection(terms)) for category, terms in CATEGORY_TERMS.items()}
    best = max(scores, key=scores.get)
    return best if scores[best] else "other"


def infer_location(text: str) -> str:
    normalized = clean_text(text)
    for place in GAZETTEER:
        if re.search(rf"\b{re.escape(place)}\b", normalized):
            return place.title()
    return ""


def normalize_event_time(value: Any) -> str:
    if value is None or str(value).strip() == "":
        return datetime.now(timezone.utc).isoformat()
    raw = str(value).strip()
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        for fmt in ("%d/%m/%Y %H:%M:%S", "%d-%m-%Y %H:%M:%S", "%d/%m/%Y %H:%M"):
            try:
                dt = datetime.strptime(raw, fmt).replace(tzinfo=timezone.utc)
                break
            except ValueError:
                dt = None
        if dt is None:
            return datetime.now(timezone.utc).isoformat()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def severity_for(category: str, magnitude: Any) -> str:
    try:
        mag = float(magnitude)
    except (TypeError, ValueError):
        mag = None
    if category == "earthquake" and mag is not None:
        if mag >= 6.0:
            return "high"
        if mag >= 4.0:
            return "moderate"
        return "low"
    return "unrated"


def transform_record(raw: dict) -> dict:
    title = str(raw.get("title") or "Untitled event").strip()
    description = str(raw.get("description") or "").strip()
    location = str(raw.get("location") or "").strip()
    combined = f"{title} {description} {location}"
    normalized_text = clean_text(combined)
    tokens = tokenize(normalized_text)
    frequency = Counter(tokens)
    keywords = [word for word, _ in frequency.most_common(8)]
    category = classify_category(combined)
    inferred = infer_location(combined)
    if not location or location.lower() in {"unknown", "lokasi tidak diketahui"}:
        location = inferred or "Tidak teridentifikasi"
    else:
        # Nama lokasi yang ditemukan pada teks berita menjadi hint; lokasi asli tetap dipertahankan.
        location = location
    try:
        latitude = float(raw["latitude"]) if raw.get("latitude") is not None else None
    except (TypeError, ValueError):
        latitude = None
    try:
        longitude = float(raw["longitude"]) if raw.get("longitude") is not None else None
    except (TypeError, ValueError):
        longitude = None
    try:
        magnitude = float(raw["magnitude"]) if raw.get("magnitude") is not None else None
    except (TypeError, ValueError):
        magnitude = None

    return {
        "provider": str(raw.get("provider") or "UNKNOWN"),
        "source_id": str(raw.get("source_id") or ""),
        "event_time": normalize_event_time(raw.get("event_time")),
        "title": title,
        "description": description,
        "clean_text": normalized_text,
        "location": location,
        "location_hint": inferred or location,
        "latitude": latitude,
        "longitude": longitude,
        "magnitude": magnitude,
        "category": category,
        "severity": severity_for(category, magnitude),
        "keywords": keywords,
        "source_url": str(raw.get("source_url") or ""),
        "data_kind": str(raw.get("data_kind") or "unknown"),
        "raw_payload": raw.get("raw_payload") or {},
    }


def transform_records(records: list[dict]) -> list[dict]:
    transformed = [transform_record(record) for record in records]
    # Filter duplikasi identik dalam satu batch berdasarkan provider + source_id.
    unique: dict[tuple[str, str], dict] = {}
    for item in transformed:
        key = (item["provider"], item["source_id"])
        if key not in unique:
            unique[key] = item
    return list(unique.values())


def text_similarity(left: str, right: str) -> float:
    a = set(tokenize(clean_text(left)))
    b = set(tokenize(clean_text(right)))
    if a and b:
        jaccard = len(a & b) / len(a | b)
    else:
        jaccard = 0.0
    sequence = SequenceMatcher(None, clean_text(left), clean_text(right)).ratio()
    return max(jaccard, sequence * 0.85)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    from math import asin, cos, radians, sin, sqrt
    radius = 6371.0
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    a = sin(dlat / 2) ** 2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon / 2) ** 2
    return 2 * radius * asin(sqrt(a))
