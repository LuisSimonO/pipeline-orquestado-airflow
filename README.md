# Pipeline Orquestado con Airflow

Pipeline ETL orquestado con Apache Airflow que extrae datos climaticos diarios de 10 ciudades desde la API de [Open-Meteo](https://open-meteo.com/), los valida, transforma y carga en PostgreSQL. Incluye reintentos automaticos, backfill historico y monitoreo via Web UI.

## Arquitectura

```
                        Apache Airflow (Docker Compose)
  ┌─────────────────────────────────────────────────────────────────┐
  │                                                                 │
  │   DAG: weather_etl_pipeline (@daily)                            │
  │                                                                 │
  │   ┌───────────┐    ┌───────────┐    ┌───────────┐              │
  │   │ check_api │───>│ extract   │───>│ validate  │              │
  │   └───────────┘    └───────────┘    └───────────┘              │
  │                                          │                      │
  │                                          v                      │
  │                    ┌───────────┐    ┌───────────┐              │
  │                    │ quality   │<───│ load      │              │
  │                    │ checks   │    │ (UPSERT)  │              │
  │                    └───────────┘    └───────────┘              │
  │                                          ^                      │
  │                                          │                      │
  │                                    ┌───────────┐              │
  │                                    │ transform │              │
  │                                    └───────────┘              │
  │                                                                 │
  │   Retry: 3 intentos con backoff exponencial (1m, 2m, 4m)       │
  │   Timeout: 15 min por tarea                                     │
  │                                                                 │
  └─────────────────────────────────────────────────────────────────┘
        │                                         │
        v                                         v
  ┌──────────────┐                        ┌──────────────┐
  │  Open-Meteo  │                        │  PostgreSQL  │
  │  Archive API │                        │  (puerto     │
  │  (fuente)    │                        │   5434)      │
  └──────────────┘                        └──────────────┘
```

## Tecnologias

| Tecnologia | Uso |
|-----------|-----|
| Apache Airflow 2.9 | Orquestador de workflows (scheduler, webserver, UI) |
| Python 3.11 | Lenguaje de los DAGs y logica ETL |
| PostgreSQL 15 x2 | Metadata de Airflow (5432) + datos del proyecto (5434) |
| psycopg 3.3.3 | Driver PostgreSQL moderno |
| requests | Llamadas HTTP a la API |
| pandas | Transformacion de datos |
| Docker Compose | Infraestructura completa containerizada |

## Estructura del proyecto

```
04-pipeline-orquestado-airflow/
├── dags/
│   ├── weather_etl_dag.py        # DAG principal (6 tareas, @daily)
│   └── utils/
│       ├── config.py             # Ciudades y parametros de la API
│       ├── extract.py            # Extraccion desde Open-Meteo
│       ├── validate.py           # Validacion pre-transformacion
│       ├── transform.py          # Limpieza y normalizacion
│       └── load.py               # UPSERT + quality checks + auditoria
├── sql/
│   └── init.sql                  # Esquema de BD + datos semilla (10 ciudades)
├── tests/
│   ├── test_extract.py           # 5 tests
│   ├── test_transform.py         # 8 tests
│   ├── test_validate.py          # 6 tests
│   └── test_dag_integrity.py     # 1 test de parseo del DAG
├── scripts/
│   └── init_connections.sh       # Crear conexiones de Airflow manualmente
├── logs/                         # Logs de Airflow (volumen Docker)
├── docker-compose.yml            # 5 servicios: 2 Postgres + init + webserver + scheduler
├── Dockerfile                    # Imagen custom con dependencias
├── requirements.txt
├── .env.example
├── PLANIFICACION.md
└── CONCEPTOS.md
```

## Setup

### 1. Levantar toda la infraestructura

```bash
cd 04-pipeline-orquestado-airflow
docker compose up --build
```

Esto levanta 5 servicios: `postgres-airflow` (metadata), `postgres-weather` (datos), `airflow-init` (setup + conexiones), `airflow-webserver` y `airflow-scheduler`.

### 2. Acceder a la Web UI

Abrir **http://localhost:8080** en el navegador.

- **Usuario:** `admin`
- **Password:** `admin`

El DAG `weather_etl_pipeline` aparece activo y listo.

### 3. Ejecutar el pipeline

**Trigger manual desde la UI:**
Click en el DAG → boton Play (▶) → "Trigger DAG"

**Trigger via CLI:**
```bash
docker compose exec airflow-webserver airflow dags trigger weather_etl_pipeline
```

### 4. Backfill de datos historicos

```bash
docker compose exec airflow-scheduler airflow dags backfill \
    --start-date 2026-03-01 \
    --end-date 2026-03-10 \
    weather_etl_pipeline
```

### 5. Ejecutar tests unitarios

```bash
python -m unittest tests.test_extract tests.test_transform tests.test_validate -v
```

## Ciudades incluidas

| Ciudad | Pais | Coordenadas |
|--------|------|------------|
| Buenos Aires | Argentina | -34.61, -58.38 |
| Santiago | Chile | -33.45, -70.65 |
| Lima | Peru | -12.04, -77.03 |
| Bogota | Colombia | 4.71, -74.07 |
| Ciudad de Mexico | Mexico | 19.43, -99.13 |
| Madrid | Espana | 40.42, -3.70 |
| Sao Paulo | Brasil | -23.55, -46.63 |
| Montevideo | Uruguay | -34.88, -56.16 |
| Quito | Ecuador | -0.18, -78.47 |
| San Jose | Costa Rica | 9.93, -84.08 |

## Esquema de base de datos

- **cities**: dimension con nombre, pais, coordenadas y timezone. 10 ciudades cargadas via seed
- **daily_weather**: hechos diarios (temperaturas, precipitacion, viento, UV, humedad, amanecer/ocaso). Constraint `UNIQUE(city_id, date)` para idempotencia
- **dag_runs_log**: auditoria propia de cada ejecucion (status, registros procesados, duracion, errores)

## Consultas de ejemplo

Para conectarse a la BD:

```bash
docker compose exec postgres-weather psql -U weather -d weather_db
```

**Resumen por ciudad (temperatura media y precipitacion total):**

```sql
SELECT c.name AS ciudad,
       COUNT(*) AS dias,
       ROUND(AVG((dw.temp_max_c + dw.temp_min_c) / 2), 1) AS temp_media,
       ROUND(SUM(dw.precipitation_mm), 1) AS precip_total_mm
FROM daily_weather dw
JOIN cities c ON c.city_id = dw.city_id
GROUP BY c.name
ORDER BY temp_media DESC;
```

**Top 10 dias mas calurosos:**

```sql
SELECT c.name AS ciudad,
       dw.date,
       dw.temp_max_c,
       dw.humidity_mean_pct
FROM daily_weather dw
JOIN cities c ON c.city_id = dw.city_id
ORDER BY dw.temp_max_c DESC
LIMIT 10;
```

**Promedio mensual por ciudad:**

```sql
SELECT c.name AS ciudad,
       TO_CHAR(dw.date, 'YYYY-MM') AS mes,
       ROUND(AVG(dw.temp_max_c), 1) AS temp_max_media,
       ROUND(AVG(dw.temp_min_c), 1) AS temp_min_media,
       ROUND(SUM(dw.precipitation_mm), 1) AS precip_total_mm
FROM daily_weather dw
JOIN cities c ON c.city_id = dw.city_id
GROUP BY c.name, TO_CHAR(dw.date, 'YYYY-MM')
ORDER BY c.name, mes;
```

**Dias con precipitacion mayor a 20mm:**

```sql
SELECT c.name AS ciudad,
       dw.date,
       dw.precipitation_mm,
       dw.weather_code
FROM daily_weather dw
JOIN cities c ON c.city_id = dw.city_id
WHERE dw.precipitation_mm > 20
ORDER BY dw.precipitation_mm DESC;
```

**Historial de ejecuciones del pipeline (auditoria):**

```sql
SELECT dag_id,
       run_id,
       task_id,
       status,
       records_processed,
       duration_seconds,
       error_message
FROM dag_runs_log
ORDER BY id DESC
LIMIT 10;
```

## Conceptos aplicados

- **Workflows as Code**: el pipeline completo se define como codigo Python (DAG), versionable en Git
- **Orquestacion**: Airflow coordina 6 tareas con dependencias explicitas (`>>`)
- **Idempotencia**: UPSERT con `ON CONFLICT DO UPDATE` evita duplicados al re-ejecutar
- **Reintentos automaticos**: 3 intentos con backoff exponencial (1m, 2m, 4m) manejados por Airflow
- **Backfill controlado**: reprocesar datos historicos usando `execution_date` como fecha logica
- **Separation of concerns**: extract, validate, transform, load como modulos independientes
- **Auditoria**: tabla `dag_runs_log` registra cada ejecucion con status, conteos y duracion
- **XComs**: las tareas comparten datos entre si via el mecanismo de Airflow (datos pequenos <48KB)
- **Containerizacion completa**: toda la infraestructura (Airflow + 2 Postgres) en Docker Compose

## Decisiones tecnicas

| Decision | Razon |
|----------|-------|
| Open-Meteo Archive API | API gratuita, sin API key, datos historicos completos |
| psycopg 3.3.3 | Driver moderno, compatible con Python 3.11+, context managers nativos |
| Puerto 5434 para datos | Evitar conflicto con PostgreSQL de Airflow (5432) y local |
| LocalExecutor | Suficiente para un solo pipeline en desarrollo, sin overhead de Celery |
| PostgreSQL x2 separados | Aislar metadata de Airflow de los datos del proyecto |
| XComs para pasar datos | 10 ciudades x 1 dia ≈ 5KB, dentro del limite recomendado |
| Sin try/except en tareas | Dejar que excepciones se propaguen para que Airflow maneje reintentos |
| `catchup=False` | Evitar ejecuciones masivas al activar el DAG; backfill manual cuando se necesite |
| Validacion como tarea separada | Detectar datos corruptos antes de transformar, sin contaminar downstream |

## Lecciones aprendidas

1. **`execution_date` no es "hoy"**: es la fecha logica que el DAG procesa, no cuando se ejecuta realmente. Un DAG `@daily` que corre el 12 de marzo tiene `execution_date = 11 de marzo`
2. **No atrapar excepciones en tareas de Airflow**: si capturas el error sin re-lanzar, Airflow cree que la tarea fue exitosa y no hace retry
3. **Reintentos automaticos funcionan**: en las pruebas, la extraccion del 8 de marzo fallo por timeout de la API y se recupero sola en el primer retry
4. **Backfill requiere idempotencia**: ejecutamos el backfill dos veces sobre los mismos 7 dias y el conteo se mantuvo en 80 registros (UPSERT)
5. **Docker Compose simplifica Airflow**: levantar webserver, scheduler y 2 bases de datos con un solo comando elimina la complejidad de instalacion
6. **`max_active_runs=1` previene problemas**: evita que multiples DAG Runs compitan por los mismos recursos o generen race conditions en la BD
