"""Validaciones de datos extraidos antes de transformar."""

import logging

logger = logging.getLogger(__name__)

REQUIRED_DAILY_FIELDS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "wind_speed_10m_max",
    "weather_code",
    "sunrise",
    "sunset",
]


def validate_extracted_data(raw_data: list[dict]) -> list[dict]:
    """Valida la estructura y contenido basico de los datos extraidos.

    Args:
        raw_data: datos crudos de la API por ciudad.

    Returns:
        Los mismos datos si pasan validacion.

    Raises:
        ValueError: si los datos no pasan las validaciones.
    """
    if not raw_data:
        raise ValueError("No se recibieron datos para validar")

    errors = []

    for entry in raw_data:
        city = entry.get("_city_name", "desconocida")

        if "daily" not in entry:
            errors.append(f"{city}: falta la clave 'daily' en la respuesta")
            continue

        daily = entry["daily"]

        for field in REQUIRED_DAILY_FIELDS:
            if field not in daily:
                errors.append(f"{city}: falta el campo '{field}'")
            elif not daily[field] or daily[field] == [None]:
                errors.append(f"{city}: campo '{field}' vacio o nulo")

        temps_max = daily.get("temperature_2m_max", [])
        temps_min = daily.get("temperature_2m_min", [])
        for t in temps_max + temps_min:
            if t is not None and not (-90 <= t <= 60):
                errors.append(f"{city}: temperatura fuera de rango ({t}°C)")

    if errors:
        error_msg = "Errores de validacion:\n" + "\n".join(f"  - {e}" for e in errors)
        raise ValueError(error_msg)

    logger.info("Validacion exitosa: %d ciudades OK", len(raw_data))
    return raw_data
