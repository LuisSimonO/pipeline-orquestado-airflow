"""Logica de transformacion: limpiar y normalizar datos de la API."""

import logging
import pandas as pd

logger = logging.getLogger(__name__)


def transform_weather_data(raw_data: list[dict]) -> list[dict]:
    """Transforma los datos crudos de la API a un formato listo para cargar.

    Args:
        raw_data: datos validados de la API por ciudad.

    Returns:
        Lista de dicts con un registro por ciudad-fecha, columnas normalizadas.
    """
    records = []

    for entry in raw_data:
        city_name = entry["_city_name"]
        latitude = entry["_latitude"]
        longitude = entry["_longitude"]
        daily = entry["daily"]
        dates = daily.get("time", [])

        for i, date in enumerate(dates):
            sunrise_raw = daily.get("sunrise", [None])[i]
            sunset_raw = daily.get("sunset", [None])[i]

            record = {
                "city_name": city_name,
                "latitude": latitude,
                "longitude": longitude,
                "date": date,
                "temp_max_c": daily.get("temperature_2m_max", [None])[i],
                "temp_min_c": daily.get("temperature_2m_min", [None])[i],
                "precipitation_mm": daily.get("precipitation_sum", [None])[i],
                "windspeed_max_kmh": daily.get("wind_speed_10m_max", [None])[i],
                "weather_code": daily.get("weather_code", [None])[i],
                "sunrise": _extract_time(sunrise_raw),
                "sunset": _extract_time(sunset_raw),
                "uv_index_max": daily.get("uv_index_max", [None])[i],
                "humidity_mean_pct": daily.get("relative_humidity_2m_mean", [None])[i],
            }
            records.append(record)

    df = pd.DataFrame(records)
    df["precipitation_mm"] = df["precipitation_mm"].clip(lower=0)
    df["windspeed_max_kmh"] = df["windspeed_max_kmh"].clip(lower=0)

    logger.info("Transformacion completa: %d registros", len(df))
    return df.to_dict(orient="records")


def _extract_time(iso_datetime: str | None) -> str | None:
    """Extrae la parte HH:MM de un datetime ISO (ej. '2025-01-15T08:03' -> '08:03')."""
    if not iso_datetime or "T" not in str(iso_datetime):
        return None
    return str(iso_datetime).split("T")[1][:5]
