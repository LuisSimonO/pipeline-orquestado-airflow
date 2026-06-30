"""Logica de extraccion: llamadas a la API Open-Meteo."""

import logging
import requests
from utils.config import CITIES, API_BASE_URL, DAILY_PARAMS

logger = logging.getLogger(__name__)


def check_api_availability():
    """Verifica que la API Open-Meteo responda correctamente."""
    test_url = (
        f"{API_BASE_URL}"
        f"?latitude=-34.61&longitude=-58.38"
        f"&start_date=2025-01-01&end_date=2025-01-01"
        f"&daily=temperature_2m_max"
    )
    response = requests.get(test_url, timeout=30)
    response.raise_for_status()
    logger.info("API Open-Meteo disponible (status %d)", response.status_code)


def extract_weather_data(logical_date: str) -> list[dict]:
    """Extrae datos meteorologicos de todas las ciudades para una fecha.

    Args:
        logical_date: fecha en formato 'YYYY-MM-DD' (execution_date de Airflow).

    Returns:
        Lista de dicts con datos crudos por ciudad.
    """
    all_data = []

    for city in CITIES:
        params = {
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "start_date": logical_date,
            "end_date": logical_date,
            "daily": ",".join(DAILY_PARAMS),
            "timezone": "auto",
        }

        logger.info("Extrayendo datos de %s para %s", city["name"], logical_date)
        response = requests.get(API_BASE_URL, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()
        data["_city_name"] = city["name"]
        data["_latitude"] = city["latitude"]
        data["_longitude"] = city["longitude"]
        all_data.append(data)

    logger.info("Extraccion completa: %d ciudades", len(all_data))
    return all_data
