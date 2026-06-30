#!/bin/bash
# Script para crear conexiones de Airflow manualmente (alternativa al airflow-init)

echo "Creando conexion postgres_weather..."
airflow connections add postgres_weather \
    --conn-type postgres \
    --conn-host postgres-weather \
    --conn-schema weather_db \
    --conn-login weather \
    --conn-password weather \
    --conn-port 5432

echo "Conexiones creadas exitosamente."
