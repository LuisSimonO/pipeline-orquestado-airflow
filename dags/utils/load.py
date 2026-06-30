"""Logica de carga: UPSERT en PostgreSQL usando psycopg 3."""

import logging
import psycopg
from psycopg.rows import dict_row

logger = logging.getLogger(__name__)

UPSERT_SQL = """
    INSERT INTO daily_weather (
        city_id, date, temp_max_c, temp_min_c, precipitation_mm,
        windspeed_max_kmh, weather_code, sunrise, sunset,
        uv_index_max, humidity_mean_pct, extracted_at, dag_run_id
    )
    VALUES (
        %(city_id)s, %(date)s, %(temp_max_c)s, %(temp_min_c)s, %(precipitation_mm)s,
        %(windspeed_max_kmh)s, %(weather_code)s, %(sunrise)s, %(sunset)s,
        %(uv_index_max)s, %(humidity_mean_pct)s, CURRENT_TIMESTAMP, %(dag_run_id)s
    )
    ON CONFLICT (city_id, date)
    DO UPDATE SET
        temp_max_c = EXCLUDED.temp_max_c,
        temp_min_c = EXCLUDED.temp_min_c,
        precipitation_mm = EXCLUDED.precipitation_mm,
        windspeed_max_kmh = EXCLUDED.windspeed_max_kmh,
        weather_code = EXCLUDED.weather_code,
        sunrise = EXCLUDED.sunrise,
        sunset = EXCLUDED.sunset,
        uv_index_max = EXCLUDED.uv_index_max,
        humidity_mean_pct = EXCLUDED.humidity_mean_pct,
        extracted_at = CURRENT_TIMESTAMP,
        dag_run_id = EXCLUDED.dag_run_id;
"""

CITY_LOOKUP_SQL = """
    SELECT city_id, latitude, longitude FROM cities;
"""


def _get_connection_string() -> str:
    """Construye el connection string desde la Connection de Airflow."""
    from airflow.hooks.base import BaseHook

    conn = BaseHook.get_connection("postgres_weather")
    return (
        f"host={conn.host} port={conn.port} "
        f"dbname={conn.schema} user={conn.login} password={conn.password}"
    )


def _build_city_map(cursor) -> dict:
    """Crea un mapa (lat, lon) -> city_id."""
    cursor.execute(CITY_LOOKUP_SQL)
    rows = cursor.fetchall()
    return {
        (round(float(r["latitude"]), 2), round(float(r["longitude"]), 2)): r["city_id"]
        for r in rows
    }


def load_to_postgres(records: list[dict], dag_run_id: str) -> int:
    """Carga registros transformados en PostgreSQL via UPSERT.

    Args:
        records: lista de dicts con datos transformados.
        dag_run_id: identificador del DAG run para trazabilidad.

    Returns:
        Cantidad de registros procesados.
    """
    conn_str = _get_connection_string()

    with psycopg.connect(conn_str, row_factory=dict_row) as conn:
        with conn.cursor() as cursor:
            city_map = _build_city_map(cursor)

            loaded = 0
            for record in records:
                lat = round(float(record["latitude"]), 2)
                lon = round(float(record["longitude"]), 2)
                city_id = city_map.get((lat, lon))

                if city_id is None:
                    logger.warning(
                        "Ciudad no encontrada: %s (%.2f, %.2f)",
                        record.get("city_name"), lat, lon,
                    )
                    continue

                params = {
                    "city_id": city_id,
                    "date": record["date"],
                    "temp_max_c": record.get("temp_max_c"),
                    "temp_min_c": record.get("temp_min_c"),
                    "precipitation_mm": record.get("precipitation_mm"),
                    "windspeed_max_kmh": record.get("windspeed_max_kmh"),
                    "weather_code": record.get("weather_code"),
                    "sunrise": record.get("sunrise"),
                    "sunset": record.get("sunset"),
                    "uv_index_max": record.get("uv_index_max"),
                    "humidity_mean_pct": record.get("humidity_mean_pct"),
                    "dag_run_id": dag_run_id,
                }
                cursor.execute(UPSERT_SQL, params)
                loaded += 1

            conn.commit()

    logger.info("Carga completa: %d registros insertados/actualizados", loaded)
    return loaded


def run_data_quality_checks(logical_date: str) -> dict:
    """Ejecuta verificaciones de calidad post-carga.

    Args:
        logical_date: fecha logica del DAG run ('YYYY-MM-DD').

    Returns:
        Dict con resultados de las verificaciones.
    """
    conn_str = _get_connection_string()
    results = {}

    with psycopg.connect(conn_str, row_factory=dict_row) as conn:
        with conn.cursor() as cursor:
            # Check 1: conteo de registros para la fecha
            cursor.execute(
                "SELECT COUNT(*) as cnt FROM daily_weather WHERE date = %s",
                (logical_date,),
            )
            results["record_count"] = cursor.fetchone()["cnt"]

            # Check 2: ciudades con datos
            cursor.execute(
                """
                SELECT COUNT(DISTINCT city_id) as cnt
                FROM daily_weather WHERE date = %s
                """,
                (logical_date,),
            )
            results["cities_with_data"] = cursor.fetchone()["cnt"]

            # Check 3: valores nulos en temperatura
            cursor.execute(
                """
                SELECT COUNT(*) as cnt FROM daily_weather
                WHERE date = %s AND (temp_max_c IS NULL OR temp_min_c IS NULL)
                """,
                (logical_date,),
            )
            results["null_temperatures"] = cursor.fetchone()["cnt"]

    expected_cities = 10
    if results["cities_with_data"] < expected_cities:
        logger.warning(
            "Solo %d/%d ciudades tienen datos para %s",
            results["cities_with_data"], expected_cities, logical_date,
        )

    if results["null_temperatures"] > 0:
        logger.warning(
            "%d registros con temperaturas nulas en %s",
            results["null_temperatures"], logical_date,
        )

    logger.info("Quality checks para %s: %s", logical_date, results)
    return results


def log_dag_execution(
    dag_id: str,
    run_id: str,
    execution_date: str,
    task_id: str,
    status: str,
    records_processed: int = 0,
    error_message: str | None = None,
    duration_seconds: float | None = None,
):
    """Registra una ejecucion en la tabla de auditoria dag_runs_log."""
    conn_str = _get_connection_string()

    with psycopg.connect(conn_str) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO dag_runs_log
                    (dag_id, run_id, execution_date, task_id, status,
                     records_processed, error_message, finished_at, duration_seconds)
                VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, %s)
                """,
                (dag_id, run_id, execution_date, task_id, status,
                 records_processed, error_message, duration_seconds),
            )
            conn.commit()
