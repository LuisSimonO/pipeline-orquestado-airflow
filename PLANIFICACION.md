# Proyecto 4: Pipeline Orquestado con Airflow

## 1. Definicion del problema

### Contexto

En los proyectos anteriores construimos pipelines ETL ejecutados con cron o schedulers simples. Esto funciona para un pipeline individual, pero en entornos reales surgen problemas:

- **Dependencias entre tareas:** una transformacion no puede ejecutarse si la extraccion fallo
- **Reintentos manuales:** si algo falla a las 3am, alguien tiene que intervenir
- **Falta de visibilidad:** no hay forma facil de ver que paso, cuando, y por que fallo
- **Escalabilidad:** manejar 5, 10 o 50 pipelines con cron se vuelve inmanejable

### Problema a resolver

Construir un pipeline ETL completo orquestado con Apache Airflow que extraiga datos de una API publica, los transforme y los cargue en PostgreSQL, demostrando:

- Definicion de workflows como codigo (DAGs)
- Dependencias explicitas entre tareas
- Reintentos automaticos con backoff
- Monitoreo y alertas integradas
- Ejecucion programada y backfill controlado

### Preguntas que responde este proyecto

1. Como se define un workflow complejo como codigo?
2. Como se manejan las dependencias entre tareas de forma declarativa?
3. Como se implementan reintentos automaticos cuando una tarea falla?
4. Como se hace backfill de datos historicos de forma controlada?
5. Como se monitorea la salud de un pipeline en produccion?

### Casos de uso reales

- Pipelines ETL nocturnos que alimentan dashboards (data teams)
- Ingestion diaria de datos de multiples APIs con dependencias
- Procesamiento batch con ventanas de ejecucion definidas
- Orquestacion de jobs de dbt, Spark, o consultas SQL programadas

---

## 2. Arquitectura: ETL Orquestado

### Que es la orquestacion de datos?

La orquestacion es el patron de coordinar, programar y monitorear la ejecucion de multiples tareas interdependientes en un pipeline de datos. A diferencia de la ejecucion directa (cron), un orquestador:

```
Sin orquestador (cron):                  Con orquestador (Airflow):

  cron -> extract.py                       Airflow Scheduler
  cron -> transform.py  (sin orden)            |
  cron -> load.py                         [extract] -> [transform] -> [load]
                                               |            |           |
  * Sin dependencias                       retry x3     retry x3    retry x3
  * Sin reintentos                             |            |           |
  * Sin visibilidad                        [alerta si falla despues de reintentos]
                                               |
                                          Web UI: estado, logs, historial
```

### Principios clave

| Principio | Descripcion | Aplicacion |
|-----------|-------------|------------|
| **Workflows as Code** | Los pipelines se definen en Python, no en UIs | DAGs versionados en Git |
| **Idempotencia** | Re-ejecutar una tarea produce el mismo resultado | UPSERT en la carga, datos particionados por fecha |
| **Dependencias explicitas** | Cada tarea sabe que necesita antes de ejecutarse | Operadores con `>>` para definir orden |
| **Observabilidad** | Cada ejecucion tiene logs, estado y metricas | Web UI de Airflow, logs por tarea |
| **Backfill controlado** | Reprocesar datos historicos sin afectar lo actual | `catchup=True` con `execution_date` |

### Componentes de Apache Airflow

```
+------------------+       +------------------+       +------------------+
|   Web Server     |       |    Scheduler     |       |    Executor      |
|  (Flask UI)      |       | (planifica DAGs) |       | (ejecuta tareas) |
|  - Estado DAGs   |       | - Lee DAG files  |       | - Local/Celery/  |
|  - Logs          |       | - Crea DAG Runs  |       |   Kubernetes     |
|  - Trigger manual|       | - Asigna tareas  |       | - Workers        |
+------------------+       +------------------+       +------------------+
         |                         |                         |
         +-----------+-------------+-------------------------+
                     |
              +------+------+
              |  Metadata   |
              |  Database   |
              | (PostgreSQL)|
              +-------------+
              Estado de DAGs, tareas,
              variables, conexiones
```

### Nuestro pipeline

```
                    Apache Airflow (Docker)
    +--------------------------------------------------+
    |                                                  |
    |   DAG: weather_etl_pipeline                      |
    |   Schedule: diario @daily                        |
    |                                                  |
    |   [check_api]                                    |
    |       |                                          |
    |       v                                          |
    |   [extract_weather_data]                         |
    |       |                                          |
    |       v                                          |
    |   [validate_extracted_data]                      |
    |       |                                          |
    |       v                                          |
    |   [transform_weather_data]                       |
    |       |                                          |
    |       v                                          |
    |   [load_to_postgres]                             |
    |       |                                          |
    |       v                                          |
    |   [run_data_quality_checks]                      |
    |                                                  |
    +--------------------------------------------------+
           |                          |
           v                          v
    +-------------+           +---------------+
    | Weather API |           |  PostgreSQL   |
    | (Open-Meteo)|           | (destino)     |
    +-------------+           +---------------+
```

---

## 3. Fuente de datos

### API: Open-Meteo (misma del proyecto 1, con extension)

Usaremos la misma API gratuita para mantener continuidad, pero ampliando la complejidad:

- **URL base:** `https://api.open-meteo.com/v1/forecast`
- **Historicos:** `https://archive-api.open-meteo.com/v1/archive`
- **Sin API key requerida**
- **Rate limit:** generoso para uso personal

### Parametros extendidos

Ademas de los datos basicos del proyecto 1, agregaremos:

| Parametro | Descripcion |
|-----------|-------------|
| `temperature_2m_max/min` | Temperatura maxima y minima |
| `precipitation_sum` | Precipitacion total diaria |
| `windspeed_10m_max` | Velocidad maxima del viento |
| `weathercode` | Codigo de condicion meteorologica |
| `sunrise/sunset` | Horas de salida y puesta del sol |
| `uv_index_max` | Indice UV maximo |
| `relative_humidity_2m_mean` | Humedad relativa media |

### Ciudades objetivo

Ampliaremos a 10 ciudades para aumentar el volumen:

| Ciudad | Latitud | Longitud |
|--------|---------|----------|
| Buenos Aires | -34.61 | -58.38 |
| Santiago | -33.45 | -70.65 |
| Lima | -12.04 | -77.03 |
| Bogota | 4.71 | -74.07 |
| Ciudad de Mexico | 19.43 | -99.13 |
| Madrid | 40.42 | -3.70 |
| Sao Paulo | -23.55 | -46.63 |
| Montevideo | -34.88 | -56.16 |
| Quito | -0.18 | -78.47 |
| San Jose CR | 9.93 | -84.08 |

---

## 4. Diseno de la base de datos

### Schema: `weather_pipeline`

```sql
-- Tabla de ciudades (dimension)
CREATE TABLE IF NOT EXISTS cities (
    city_id     SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    country     VARCHAR(100) NOT NULL,
    latitude    DECIMAL(8,4) NOT NULL,
    longitude   DECIMAL(8,4) NOT NULL,
    timezone    VARCHAR(50) NOT NULL,
    UNIQUE(latitude, longitude)
);

-- Tabla de datos meteorologicos diarios (hechos)
CREATE TABLE IF NOT EXISTS daily_weather (
    id                  SERIAL PRIMARY KEY,
    city_id             INTEGER NOT NULL REFERENCES cities(city_id),
    date                DATE NOT NULL,
    temp_max_c          DECIMAL(5,2),
    temp_min_c          DECIMAL(5,2),
    precipitation_mm    DECIMAL(7,2),
    windspeed_max_kmh   DECIMAL(6,2),
    weather_code        INTEGER,
    sunrise             TIME,
    sunset              TIME,
    uv_index_max        DECIMAL(4,2),
    humidity_mean_pct   DECIMAL(5,2),
    extracted_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    dag_run_id          VARCHAR(255),
    UNIQUE(city_id, date)
);

-- Tabla de ejecuciones del DAG (auditoria)
CREATE TABLE IF NOT EXISTS dag_runs_log (
    id              SERIAL PRIMARY KEY,
    dag_id          VARCHAR(255) NOT NULL,
    run_id          VARCHAR(255) NOT NULL,
    execution_date  TIMESTAMP NOT NULL,
    task_id         VARCHAR(255),
    status          VARCHAR(50) NOT NULL,
    records_processed INTEGER DEFAULT 0,
    error_message   TEXT,
    started_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    finished_at     TIMESTAMP,
    duration_seconds DECIMAL(10,2)
);

-- Indices para consultas frecuentes
CREATE INDEX idx_daily_weather_date ON daily_weather(date);
CREATE INDEX idx_daily_weather_city_date ON daily_weather(city_id, date);
CREATE INDEX idx_dag_runs_log_dag_date ON dag_runs_log(dag_id, execution_date);
```

### Justificacion

- **`cities`**: dimension reutilizable, separada de los hechos
- **`daily_weather`**: constraint UNIQUE(city_id, date) garantiza idempotencia via UPSERT
- **`dag_runs_log`**: tabla propia de auditoria (complementa los logs internos de Airflow)
- **`dag_run_id`**: en daily_weather permite rastrear que ejecucion inserto cada registro

---

## 5. Estructura del proyecto

```
04-pipeline-orquestado-airflow/
├── PLANIFICACION.md              # Este documento
├── CONCEPTOS.md                  # Teoria y conceptos estudiados
├── README.md                     # Documentacion final del proyecto
├── .env.example                  # Template de variables de entorno
├── docker-compose.yml            # Airflow + PostgreSQL (todo containerizado)
├── Dockerfile                    # Imagen custom de Airflow con dependencias
├── requirements.txt              # Dependencias Python del proyecto
│
├── dags/                         # DAGs de Airflow (montado como volumen)
│   ├── weather_etl_dag.py        # DAG principal del pipeline
│   └── utils/                    # Modulos auxiliares usados por los DAGs
│       ├── __init__.py
│       ├── extract.py            # Logica de extraccion
│       ├── transform.py          # Logica de transformacion
│       ├── load.py               # Logica de carga
│       ├── validate.py           # Validaciones de calidad
│       └── config.py             # Configuracion de ciudades y parametros
│
├── sql/
│   └── init.sql                  # Schema inicial de la BD
│
├── tests/
│   ├── test_extract.py           # Tests de extraccion
│   ├── test_transform.py         # Tests de transformacion
│   ├── test_load.py              # Tests de carga
│   └── test_dag_integrity.py     # Test de que el DAG parsea correctamente
│
├── scripts/
│   └── init_connections.sh       # Script para crear conexiones en Airflow
│
└── logs/                         # Logs de Airflow (volumen Docker)
```

### Notas sobre la estructura

- **`dags/`**: Airflow escanea este directorio buscando DAGs. Todo lo que no sea un DAG va en subdirectorios
- **`utils/`** dentro de dags: necesario para que Airflow pueda importar los modulos
- **`Dockerfile`**: imagen custom basada en `apache/airflow` para agregar nuestras dependencias
- **`docker-compose.yml`**: levanta todo el ecosistema (webserver, scheduler, postgres x2)

---

## 6. Tecnologias y dependencias

| Tecnologia | Version | Uso |
|-----------|---------|-----|
| Apache Airflow | 2.9+ | Orquestador de workflows |
| Python | 3.11+ | Lenguaje de los DAGs y logica ETL |
| PostgreSQL | 15 | Base de datos destino + metadata de Airflow |
| Docker | 24+ | Contenedorizacion de toda la infraestructura |
| Docker Compose | 2.x | Orquestacion de contenedores |
| requests | latest | Llamadas HTTP a la API |
| psycopg[binary] | 3.3.3 | Conexion a PostgreSQL desde Python (psycopg 3) |
| pandas | latest | Transformacion de datos |

### Por que estas tecnologias?

- **Airflow**: estandar de la industria para orquestacion batch. Usado por Airbnb, Spotify, Uber, etc.
- **Docker Compose**: permite levantar todo el ecosistema de Airflow (webserver, scheduler, BD de metadata) con un solo comando
- **PostgreSQL x2**: una instancia para metadata de Airflow (puerto 5432), otra para nuestros datos (puerto 5434 en host)
- **pandas**: ya lo conocemos del proyecto 1, bueno para transformaciones tabulares

---

## 7. Flujo del pipeline

### Ejecucion diaria (happy path)

```
@daily (00:00 UTC)
        |
        v
  +------------+     Ping a la API para verificar
  | check_api  |---- disponibilidad antes de empezar
  +------------+
        |
        | OK
        v
  +------------------+     Para cada ciudad: llamar a la API
  | extract_weather  |---- y obtener datos del dia anterior
  | _data            |     (execution_date = ayer)
  +------------------+
        |
        v
  +------------------+     Verificar que los datos extraidos
  | validate_        |---- tienen el formato esperado:
  | extracted_data   |     campos no nulos, rangos validos
  +------------------+
        |
        v
  +------------------+     Limpiar, enriquecer, normalizar:
  | transform_       |---- renombrar columnas, convertir tipos,
  | weather_data     |     calcular campos derivados
  +------------------+
        |
        v
  +------------------+     UPSERT en PostgreSQL con
  | load_to_         |---- conflict en (city_id, date)
  | postgres         |     + registrar dag_run_id
  +------------------+
        |
        v
  +------------------+     Queries de verificacion:
  | run_data_        |---- conteo de registros, valores
  | quality_checks   |     nulos, rangos, duplicados
  +------------------+
        |
        v
     EXITO -> log en dag_runs_log
```

### Flujo de errores

```
  [cualquier tarea]
        |
     FALLA
        |
        v
  Reintento 1 (espera 1 min)
        |
     FALLA
        |
        v
  Reintento 2 (espera 5 min)
        |
     FALLA
        |
        v
  Reintento 3 (espera 10 min)
        |
     FALLA
        |
        v
  Tarea marcada FAILED
  DAG Run marcado FAILED
  Log en dag_runs_log con error_message
```

---

## 8. Plan de implementacion

| Paso | Tarea | Descripcion |
|------|-------|-------------|
| 1 | Setup Docker Compose | Configurar Airflow con LocalExecutor + 2 instancias PostgreSQL |
| 2 | Schema de BD | Crear script SQL con tablas, indices y datos seed |
| 3 | Configuracion | Variables de entorno, conexiones de Airflow, config de ciudades |
| 4 | DAG base | Crear DAG con tareas vacias (PythonOperator) y dependencias |
| 5 | Extraccion | Implementar logica de extraccion con manejo de errores |
| 6 | Validacion | Implementar checks de datos extraidos antes de transformar |
| 7 | Transformacion | Limpiar, enriquecer y normalizar datos |
| 8 | Carga | UPSERT en PostgreSQL con registro de dag_run_id |
| 9 | Calidad | Queries de verificacion post-carga |
| 10 | Auditoria | Logging de cada ejecucion en dag_runs_log |
| 11 | Tests | Tests unitarios + test de integridad del DAG |
| 12 | Documentacion | README con arquitectura, setup, decisiones y lecciones |

---

## 9. Temas de estudio previos

Antes de implementar, estudiar y documentar en `CONCEPTOS.md`:

| Tema | Por que es importante |
|------|----------------------|
| **Apache Airflow: conceptos fundamentales** | DAGs, operadores, tareas, scheduler, executor - la base de todo |
| **Arquitectura de Airflow** | Webserver, scheduler, executor, metadata DB - entender que hace cada pieza |
| **DAGs: estructura y ciclo de vida** | Como se definen, parsean, programan y ejecutan los DAGs |
| **Operadores de Airflow** | PythonOperator, BashOperator, PostgresOperator y cuando usar cada uno |
| **XComs (cross-communication)** | Como las tareas comparten datos entre si |
| **Connections y Variables** | Como Airflow maneja credenciales y configuracion de forma segura |
| **Execution date y data interval** | Concepto fundamental: la fecha logica vs la fecha real de ejecucion |
| **Backfill y catchup** | Como reprocesar datos historicos de forma controlada |
| **Docker Compose para Airflow** | Como containerizar todo el ecosistema de Airflow |
| **Task dependencies y trigger rules** | Como definir el orden y condiciones de ejecucion |

---

## 10. Criterios de exito

### Funcionales

- [ ] El DAG se ejecuta diariamente sin intervencion manual
- [ ] Los datos de 10 ciudades se extraen, transforman y cargan correctamente
- [ ] Las tareas tienen dependencias explicitas y se ejecutan en orden
- [ ] Los reintentos funcionan automaticamente ante fallos transitorios
- [ ] El backfill permite cargar datos historicos (al menos 30 dias)
- [ ] La tabla dag_runs_log registra cada ejecucion

### Tecnicos

- [ ] Todo corre en Docker Compose (un solo `docker compose up`)
- [ ] El DAG parsea sin errores (test de integridad)
- [ ] Cada tarea tiene timeout configurado
- [ ] Las conexiones a BD se manejan via Airflow Connections (no hardcoded)
- [ ] Los tests unitarios pasan al 100%
- [ ] El pipeline es idempotente (re-ejecutar no duplica datos)

### De aprendizaje

- [ ] Entender la diferencia entre execution_date y la fecha real
- [ ] Saber cuando usar PythonOperator vs otros operadores
- [ ] Entender como Airflow maneja el estado de las tareas
- [ ] Poder explicar el flujo completo: scheduler -> executor -> worker -> resultado
- [ ] Saber hacer debug de un DAG que falla usando la Web UI
