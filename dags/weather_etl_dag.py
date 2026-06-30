"""
DAG: weather_etl_pipeline
Pipeline ETL orquestado con Airflow para datos climaticos de Open-Meteo.

Flujo: check_api >> extract >> validate >> transform >> load >> quality_checks
Schedule: diario (@daily)
"""

import time
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.extract import check_api_availability, extract_weather_data
from utils.validate import validate_extracted_data
from utils.transform import transform_weather_data
from utils.load import load_to_postgres, run_data_quality_checks, log_dag_execution

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=15),
}


# --- Funciones callable para cada tarea ---

def _check_api(**kwargs):
    check_api_availability()


def _extract(**kwargs):
    ds = kwargs["ds"]
    data = extract_weather_data(logical_date=ds)
    return data


def _validate(**kwargs):
    ti = kwargs["ti"]
    raw_data = ti.xcom_pull(task_ids="extract_weather_data")
    validated = validate_extracted_data(raw_data)
    return validated


def _transform(**kwargs):
    ti = kwargs["ti"]
    validated_data = ti.xcom_pull(task_ids="validate_extracted_data")
    transformed = transform_weather_data(validated_data)
    return transformed


def _load(**kwargs):
    ti = kwargs["ti"]
    ds = kwargs["ds"]
    dag_run = kwargs["dag_run"]
    records = ti.xcom_pull(task_ids="transform_weather_data")

    start = time.time()
    try:
        count = load_to_postgres(records=records, dag_run_id=dag_run.run_id)
        duration = time.time() - start
        log_dag_execution(
            dag_id=dag_run.dag_id,
            run_id=dag_run.run_id,
            execution_date=ds,
            task_id="load_to_postgres",
            status="success",
            records_processed=count,
            duration_seconds=round(duration, 2),
        )
        return count
    except Exception as e:
        duration = time.time() - start
        log_dag_execution(
            dag_id=dag_run.dag_id,
            run_id=dag_run.run_id,
            execution_date=ds,
            task_id="load_to_postgres",
            status="failed",
            error_message=str(e),
            duration_seconds=round(duration, 2),
        )
        raise


def _quality_checks(**kwargs):
    ds = kwargs["ds"]
    results = run_data_quality_checks(logical_date=ds)
    return results


# --- Definicion del DAG ---

with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    description="Pipeline ETL diario de datos climaticos desde Open-Meteo",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["etl", "weather", "postgres"],
    max_active_runs=1,
) as dag:

    check_api = PythonOperator(
        task_id="check_api",
        python_callable=_check_api,
    )

    extract = PythonOperator(
        task_id="extract_weather_data",
        python_callable=_extract,
    )

    validate = PythonOperator(
        task_id="validate_extracted_data",
        python_callable=_validate,
    )

    transform = PythonOperator(
        task_id="transform_weather_data",
        python_callable=_transform,
    )

    load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=_load,
    )

    quality_checks = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=_quality_checks,
    )

    check_api >> extract >> validate >> transform >> load >> quality_checks
