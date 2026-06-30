# Conceptos - Proyecto 4: Pipeline Orquestado con Airflow

Documento de estudio previo a la implementacion. Cada concepto incluye definicion, como funciona, y como lo aplicaremos en este proyecto.

---

## 1. Apache Airflow: Que es y por que existe

### Definicion

Apache Airflow es una plataforma open-source para crear, programar y monitorear workflows (flujos de trabajo) de forma programatica. Fue creado por Airbnb en 2014 y donado a la Apache Software Foundation en 2016.

### El problema que resuelve

Antes de los orquestadores, los equipos de datos usaban:

```
Cron jobs:
  * Sin visibilidad del estado
  * Sin dependencias entre tareas
  * Sin reintentos automaticos
  * Sin interfaz para monitoreo
  * Dificil de mantener a escala

Scripts encadenados:
  * Logica de orquestacion mezclada con logica de negocio
  * Dificil de testear
  * No hay historial de ejecuciones
```

Airflow resuelve esto con un principio central: **workflows as code**. Los pipelines se definen como codigo Python, lo que permite:

- Versionarlos en Git
- Testearlos con frameworks de testing
- Revisarlos en code review
- Parametrizarlos dinamicamente

### Filosofia de Airflow

Airflow **no es** una herramienta de procesamiento de datos. No mueve datos. Airflow **orquesta**: le dice a otras herramientas (Python scripts, queries SQL, Spark jobs, APIs) **cuando** ejecutarse y **en que orden**.

```
Analogia:

  Airflow = Director de orquesta
  Tareas  = Musicos (cada uno toca su instrumento)
  DAG     = Partitura (define que se toca y en que orden)

  El director no toca ningun instrumento,
  pero sin el, la orquesta seria un caos.
```

### Alternativas en el mercado

| Herramienta | Tipo | Diferencia con Airflow |
|-------------|------|----------------------|
| **Prefect** | Open-source | Mas Pythonico, menos config, cloud-native |
| **Dagster** | Open-source | Orientado a assets, type-safe, mejor testing |
| **Luigi** | Open-source | Mas simple, de Spotify, menos features |
| **AWS Step Functions** | Cloud managed | Serverless, solo AWS, basado en JSON |
| **Azure Data Factory** | Cloud managed | UI-first, solo Azure, menos flexible |
| **Google Cloud Composer** | Cloud managed | Airflow managed por GCP |
| **AWS MWAA** | Cloud managed | Airflow managed por AWS |

Airflow sigue siendo el estandar de facto por su ecosistema, comunidad y flexibilidad.

### Aplicacion en este proyecto

Usaremos Airflow para orquestar nuestro pipeline ETL climatico. Cada fase del ETL (extract, validate, transform, load, quality check) sera una tarea independiente coordinada por un DAG.

---

## 2. Arquitectura de Airflow

### Componentes principales

Airflow tiene 4 componentes fundamentales que trabajan juntos:

```
+------------------------------------------------------------------+
|                        AIRFLOW CLUSTER                           |
|                                                                  |
|  +---------------+    +----------------+    +-----------------+  |
|  |  Web Server   |    |   Scheduler    |    |    Executor     |  |
|  |               |    |                |    |                 |  |
|  | - Flask app   |    | - Loop infinito|    | - Ejecuta tasks |  |
|  | - UI/REST API |    | - Lee DAG files|    | - Tipos:        |  |
|  | - Logs viewer |    | - Crea DagRuns |    |   * Local       |  |
|  | - DAG trigger |    | - Programa     |    |   * Celery      |  |
|  |               |    |   tareas       |    |   * Kubernetes  |  |
|  +-------+-------+    +-------+--------+    +--------+--------+  |
|          |                     |                      |          |
|          +----------+----------+----------------------+          |
|                     |                                            |
|              +------+------+                                     |
|              |  Metadata   |          +------------------+       |
|              |  Database   |          |   DAGs Folder    |       |
|              | (PostgreSQL)|          | (Python files)   |       |
|              +-------------+          +------------------+       |
|                                                                  |
+------------------------------------------------------------------+
```

### Que hace cada componente

**Web Server:**
- Interfaz grafica (UI) para ver el estado de DAGs y tareas
- Permite disparar ejecuciones manuales
- Muestra logs de cada tarea en tiempo real
- Expone una REST API para integraciones

**Scheduler:**
- Es el "cerebro" de Airflow
- Escanea la carpeta de DAGs periodicamente (por defecto cada 30s)
- Determina que DAGs necesitan ejecutarse segun su schedule
- Crea DAG Runs y asigna tareas al Executor
- Maneja reintentos y timeouts

**Executor:**
- Ejecuta las tareas que el Scheduler le asigna
- Tipos principales:
  - `LocalExecutor`: ejecuta tareas como subprocesos en la misma maquina (bueno para desarrollo)
  - `CeleryExecutor`: distribuye tareas a workers via message broker (produccion)
  - `KubernetesExecutor`: cada tarea es un pod de Kubernetes (produccion cloud)

**Metadata Database:**
- Almacena TODO el estado de Airflow: DAGs, tareas, ejecuciones, variables, conexiones
- PostgreSQL en produccion (SQLite solo para pruebas locales)
- Es el punto de verdad del sistema

### Flujo de una ejecucion

```
1. Scheduler lee weather_etl_dag.py
       |
2. Scheduler detecta: "es hora de ejecutar este DAG"
       |
3. Scheduler crea un DagRun en la Metadata DB
       |
4. Scheduler crea TaskInstances para cada tarea
       |
5. Scheduler marca la primera tarea como "queued"
       |
6. Executor toma la tarea "queued" y la ejecuta
       |
7. Tarea se ejecuta -> resultado se guarda en Metadata DB
       |
8. Scheduler ve que la tarea termino y marca la siguiente como "queued"
       |
9. Se repite hasta completar todas las tareas
       |
10. Web Server muestra el estado actualizado en la UI
```

### Aplicacion en este proyecto

Usaremos **LocalExecutor** (suficiente para desarrollo y un solo pipeline). Tendremos dos PostgreSQL: uno para metadata de Airflow y otro para nuestros datos de clima.

---

## 3. DAGs: Estructura y ciclo de vida

### Que es un DAG?

DAG = **Directed Acyclic Graph** (Grafo Dirigido Aciclico)

- **Dirigido**: las conexiones entre tareas tienen direccion (A -> B significa "A va antes que B")
- **Aciclico**: no hay ciclos (una tarea no puede depender de si misma, directa o indirectamente)
- **Grafo**: es una estructura de nodos (tareas) conectados por aristas (dependencias)

```
Valido (DAG):              NO valido (tiene ciclo):

  A -> B -> D                A -> B -> C
       |                          ^   |
       v                          |   v
       C                          +-- D
```

### Anatomia de un DAG en Airflow

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# 1. Argumentos por defecto (se aplican a todas las tareas)
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,        # No depende de la ejecucion anterior
    'email_on_failure': False,
    'retries': 3,                    # Reintentar 3 veces si falla
    'retry_delay': timedelta(minutes=5),  # Esperar 5 min entre reintentos
}

# 2. Definicion del DAG
with DAG(
    dag_id='weather_etl_pipeline',   # Identificador unico
    default_args=default_args,
    description='Pipeline ETL de datos climaticos',
    schedule_interval='@daily',      # Se ejecuta diariamente
    start_date=datetime(2025, 1, 1), # Desde cuando puede ejecutarse
    catchup=False,                   # No ejecutar fechas pasadas al activar
    tags=['etl', 'weather'],         # Tags para filtrar en la UI
    max_active_runs=1,               # Solo una ejecucion a la vez
) as dag:

    # 3. Definicion de tareas
    extract = PythonOperator(
        task_id='extract_weather_data',
        python_callable=extract_function,
    )

    transform = PythonOperator(
        task_id='transform_weather_data',
        python_callable=transform_function,
    )

    load = PythonOperator(
        task_id='load_to_postgres',
        python_callable=load_function,
    )

    # 4. Dependencias
    extract >> transform >> load
```

### Ciclo de vida de un DAG

```
1. ARCHIVO PYTHON     El scheduler detecta un .py nuevo en /dags
       |
2. PARSING            Airflow ejecuta el archivo para descubrir el DAG
       |               (esto pasa cada dag_dir_list_interval segundos)
       |
3. REGISTRADO         El DAG aparece en la UI (pausado por defecto)
       |
4. ACTIVADO           Un usuario lo activa en la UI (toggle ON)
       |
5. SCHEDULED          El scheduler determina que es hora de ejecutar
       |               basandose en schedule_interval y start_date
       |
6. RUNNING            Se crea un DAG Run y las tareas se ejecutan
       |
7. SUCCESS/FAILED     Todas las tareas terminan (o alguna falla)
```

### Estados de una tarea

```
  none -> scheduled -> queued -> running -> success
                                    |
                                    +-> failed -> up_for_retry -> scheduled (retry)
                                    |
                                    +-> failed (sin mas reintentos)
```

| Estado | Significado | Color en UI |
|--------|-------------|-------------|
| `none` | Tarea no ha sido evaluada | - |
| `scheduled` | Dependencias cumplidas, lista para ejecutar | - |
| `queued` | Enviada al executor, esperando worker | - |
| `running` | En ejecucion | Verde claro |
| `success` | Completo exitosamente | Verde |
| `failed` | Fallo (sin mas reintentos) | Rojo |
| `up_for_retry` | Fallo, esperando para reintentar | Amarillo |
| `skipped` | Se salto (por branching o trigger rules) | Rosa |

### Aplicacion en este proyecto

Nuestro DAG `weather_etl_pipeline` tendra 6 tareas en secuencia lineal. Usaremos `catchup=False` inicialmente, y luego practicaremos backfill manual para cargar datos historicos.

---

## 4. Operadores de Airflow

### Que es un Operador?

Un operador es una **plantilla para una tarea**. Define **que** se va a ejecutar. Cuando un operador se instancia dentro de un DAG, se convierte en una **tarea** (task).

```
Operador = Clase (plantilla)
Tarea    = Instancia (operador configurado dentro de un DAG)

Analogia:
  PythonOperator = "capacidad de ejecutar Python"
  extract_task   = "ejecutar la funcion extract_weather() el 2025-01-15"
```

### Operadores principales

**PythonOperator** - Ejecuta una funcion Python

```python
from airflow.operators.python import PythonOperator

def mi_funcion(**kwargs):
    # kwargs contiene informacion del contexto de Airflow
    execution_date = kwargs['ds']  # '2025-01-15'
    print(f"Procesando datos del {execution_date}")
    return {"registros": 42}  # Se guarda en XCom automaticamente

tarea = PythonOperator(
    task_id='mi_tarea',
    python_callable=mi_funcion,
    provide_context=True,  # Inyecta kwargs de Airflow (en Airflow 2.x es automatico)
)
```

**BashOperator** - Ejecuta un comando bash

```python
from airflow.operators.bash import BashOperator

tarea = BashOperator(
    task_id='verificar_api',
    bash_command='curl -s -o /dev/null -w "%{http_code}" https://api.open-meteo.com/v1/forecast',
)
```

**PostgresOperator** - Ejecuta SQL en PostgreSQL

```python
from airflow.providers.postgres.operators.postgres import PostgresOperator

tarea = PostgresOperator(
    task_id='crear_tabla',
    postgres_conn_id='postgres_weather',  # Conexion configurada en Airflow
    sql='sql/init.sql',                   # Archivo SQL
)
```

**Sensors** - Esperan a que una condicion se cumpla

```python
from airflow.sensors.http_sensor import HttpSensor

check = HttpSensor(
    task_id='check_api',
    http_conn_id='open_meteo_api',
    endpoint='v1/forecast?latitude=-34.61&longitude=-58.38&daily=temperature_2m_max',
    poke_interval=60,      # Verificar cada 60 segundos
    timeout=300,            # Timeout despues de 5 minutos
)
```

### Cual usar y cuando?

| Operador | Usar cuando... |
|----------|---------------|
| `PythonOperator` | Necesitas ejecutar logica personalizada en Python |
| `BashOperator` | Necesitas ejecutar comandos de shell simples |
| `PostgresOperator` | Necesitas ejecutar SQL directamente (CREATE, INSERT, queries) |
| `HttpSensor` | Necesitas esperar a que una API este disponible |
| `SqlSensor` | Necesitas esperar a que datos existan en una tabla |

### Aplicacion en este proyecto

- **HttpSensor**: para verificar que la API Open-Meteo esta disponible
- **PythonOperator**: para extract, validate, transform, load y quality checks (logica custom)

---

## 5. XComs (Cross-Communication)

### Que son?

XCom = **Cross-Communication**. Es el mecanismo de Airflow para que las tareas compartan pequenos fragmentos de datos entre si.

### Como funciona?

```
  Tarea A                          Tarea B
  -------                          -------
  return {"data": [1,2,3]}   -->   ti.xcom_pull(task_ids='tarea_a')
  (se guarda en Metadata DB)       (lee de Metadata DB)
```

### Push y Pull

```python
# PUSH: La tarea A envia datos
def extract(**kwargs):
    data = call_api()
    return data  # El return de PythonOperator se guarda automaticamente como XCom

# PULL: La tarea B recibe datos
def transform(**kwargs):
    ti = kwargs['ti']  # TaskInstance
    raw_data = ti.xcom_pull(task_ids='extract_weather_data')
    # raw_data contiene lo que retorno extract()
    transformed = clean(raw_data)
    return transformed
```

### Limitaciones importantes

```
CUIDADO: XComs NO son para datos grandes

  OK:     {"records_count": 150, "status": "ok"}         # Pocos KB
  OK:     [{"city": "BA", "temp": 25.3}, ...]             # <48KB idealmente
  MAL:    DataFrame de 1 millon de filas                   # Demasiado grande
  MAL:    Archivo CSV de 500MB                             # Nunca por XCom
```

Los XComs se almacenan en la Metadata DB. Si pasas datos muy grandes:
- La DB de metadata crece descontroladamente
- Las queries a la DB se vuelven lentas
- El serializar/deserializar es costoso

### Alternativas para datos grandes

| Tamano | Solucion |
|--------|----------|
| < 48 KB | XCom directamente |
| 48 KB - 10 MB | XCom con JSON serializado |
| > 10 MB | Archivos intermedios (S3, disco local, staging table) |

### Aplicacion en este proyecto

Usaremos XComs para pasar datos entre tareas, pero con cuidado:
- extract -> validate: datos de 10 ciudades x 1 dia (~5KB) via XCom
- validate -> transform: mismos datos si pasan validacion
- transform -> load: datos transformados (~5KB)
- load -> quality_check: solo metadata (conteo de registros insertados)

Como estamos procesando solo 10 ciudades por dia, los datos son lo suficientemente pequenos para XCom.

---

## 6. Connections y Variables

### Connections

Las **Connections** son la forma de Airflow de almacenar credenciales para sistemas externos de forma centralizada y segura.

```
Airflow UI > Admin > Connections

  Connection Id:  postgres_weather
  Connection Type: Postgres
  Host:           postgres-weather     (nombre del servicio en Docker)
  Schema:         weather_db
  Login:          airflow
  Password:       airflow
  Port:           5432
```

### Como se usan en el codigo

```python
# Opcion 1: Usar un Hook (recomendado)
from airflow.providers.postgres.hooks.postgres import PostgresHook

def load_data(**kwargs):
    hook = PostgresHook(postgres_conn_id='postgres_weather')
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute("INSERT INTO ...")
    conn.commit()

# Opcion 2: Usar un Operator que recibe conn_id
PostgresOperator(
    task_id='run_query',
    postgres_conn_id='postgres_weather',
    sql='SELECT count(*) FROM daily_weather',
)
```

### Variables

Las **Variables** son pares clave-valor para configuracion que puede cambiar sin modificar el codigo del DAG.

```
Airflow UI > Admin > Variables

  Key:   weather_api_base_url
  Value: https://api.open-meteo.com/v1/forecast

  Key:   weather_cities_config
  Value: {"cities": [{"name": "Buenos Aires", "lat": -34.61, "lon": -58.38}, ...]}
```

```python
from airflow.models import Variable

# Leer una variable
api_url = Variable.get("weather_api_base_url")

# Leer una variable JSON
cities = Variable.get("weather_cities_config", deserialize_json=True)
```

### Buenas practicas

```
SI:
  - Credenciales en Connections (nunca hardcoded)
  - Configuracion que cambia en Variables
  - Usar conn_id en operadores

NO:
  - Passwords en el codigo del DAG
  - URLs hardcoded que podrian cambiar
  - Variables.get() fuera de funciones (se ejecuta en parsing, no en runtime)
```

### Aplicacion en este proyecto

- **Connection `postgres_weather`**: conexion a nuestra BD de datos
- **Connection `open_meteo_api`**: URL base de la API (para HttpSensor)
- Las credenciales se configuraran via script de inicializacion o variables de entorno

---

## 7. Execution Date y Data Interval

### El concepto mas confuso de Airflow

El `execution_date` (o `logical_date` en Airflow 2.2+) es la fecha **logica** que el DAG esta procesando, NO la fecha en que se ejecuta realmente.

```
Ejemplo con schedule @daily y start_date = 2025-01-01:

  Dia real: 2025-01-02 a las 00:00 UTC
  Airflow ejecuta el DAG con:
    execution_date = 2025-01-01    <-- el dia que se PROCESA
    data_interval_start = 2025-01-01
    data_interval_end   = 2025-01-02

  Dia real: 2025-01-03 a las 00:00 UTC
  Airflow ejecuta el DAG con:
    execution_date = 2025-01-02
    data_interval_start = 2025-01-02
    data_interval_end   = 2025-01-03
```

### Por que es asi?

Porque un DAG que procesa datos del "dia 15 de enero" solo puede ejecutarse **despues** de que termine ese dia (cuando todos los datos estan disponibles).

```
Linea de tiempo:

  Ene 15          Ene 16 00:00
  |--- datos del dia 15 ---|-- Airflow ejecuta con execution_date=Ene 15
                               (procesa datos de ayer)
```

### Visualizacion

```
  |-------- data interval --------|
  |                                |
  data_interval_start    data_interval_end
  (= execution_date)    (= momento real de ejecucion)

  Para @daily:
  |--- 24 horas ---|
  Ene 15            Ene 16  <-- el DAG run se dispara AQUI
```

### Como acceder en el codigo

```python
def extract(**kwargs):
    # Forma 1: kwargs
    ds = kwargs['ds']                    # '2025-01-15' (string)
    ds_nodash = kwargs['ds_nodash']      # '20250115'

    # Forma 2: Jinja templates (en parametros de operadores)
    # '{{ ds }}' se reemplaza por '2025-01-15'

    # Forma 3: data_interval (Airflow 2.2+)
    start = kwargs['data_interval_start']  # pendulum datetime
    end = kwargs['data_interval_end']      # pendulum datetime

    # Usar la fecha logica para consultar la API
    api_url = f"https://archive-api.open-meteo.com/v1/archive?start_date={ds}&end_date={ds}"
```

### Errores comunes

```
ERROR: Usar datetime.now() en vez de execution_date

  # MAL: si re-ejecutas el DAG, siempre trae datos de "hoy"
  def extract():
      today = datetime.now().strftime('%Y-%m-%d')
      data = call_api(date=today)

  # BIEN: usa la fecha logica, asi el backfill funciona correctamente
  def extract(**kwargs):
      logical_date = kwargs['ds']
      data = call_api(date=logical_date)
```

### Aplicacion en este proyecto

Cada ejecucion del DAG usara `execution_date` para determinar que dia procesar. Esto nos permite:
- Ejecutar el pipeline para "ayer" automaticamente
- Hacer backfill de los ultimos 30 dias sin cambiar codigo
- Re-ejecutar un dia especifico si fallo, obteniendo los mismos datos

---

## 8. Backfill y Catchup

### Que es backfill?

**Backfill** es el proceso de ejecutar un DAG para fechas pasadas, procesando datos historicos que no se procesaron en su momento.

```
Escenario: Creaste el DAG el 15 de enero, pero necesitas datos desde el 1 de enero.

  Sin backfill:
  Ene 1 ... Ene 14 -> sin datos
  Ene 15 ->           primer DAG run

  Con backfill:
  Ene 1  -> DAG run (execution_date=Ene 1)
  Ene 2  -> DAG run (execution_date=Ene 2)
  ...
  Ene 14 -> DAG run (execution_date=Ene 14)
  Ene 15 -> DAG run (execution_date=Ene 15)
```

### Catchup

El parametro `catchup` en el DAG controla si Airflow ejecuta automaticamente los runs pasados al activar un DAG:

```python
# catchup=True: Airflow ejecuta TODOS los runs desde start_date hasta hoy
DAG(
    start_date=datetime(2025, 1, 1),
    schedule_interval='@daily',
    catchup=True,   # Ejecutara ~15 runs al activarlo el 15 de enero
)

# catchup=False: Airflow solo ejecuta el run mas reciente
DAG(
    start_date=datetime(2025, 1, 1),
    schedule_interval='@daily',
    catchup=False,  # Solo ejecuta el run de ayer al activarlo
)
```

### Backfill manual via CLI

```bash
# Ejecutar el DAG para un rango de fechas especifico
airflow dags backfill \
    --start-date 2025-01-01 \
    --end-date 2025-01-31 \
    weather_etl_pipeline

# Esto crea 31 DAG Runs, uno por cada dia
```

### Requisito critico: idempotencia

Para que el backfill funcione correctamente, el pipeline DEBE ser idempotente:

```
Si ejecuto el DAG para Ene 15 dos veces:
  - Primera vez: inserta 10 registros
  - Segunda vez: actualiza los mismos 10 registros (UPSERT)
  - Resultado: exactamente 10 registros (no 20)

Esto se logra con:
  INSERT INTO daily_weather (city_id, date, temp_max_c, ...)
  VALUES (...)
  ON CONFLICT (city_id, date)
  DO UPDATE SET temp_max_c = EXCLUDED.temp_max_c, ...
```

### Aplicacion en este proyecto

1. Iniciaremos con `catchup=False` para probar el DAG con datos de ayer
2. Una vez validado, haremos backfill manual de 30 dias via CLI
3. El UPSERT en la carga garantiza idempotencia para re-ejecuciones

---

## 9. Docker Compose para Airflow

### Por que Docker?

Airflow tiene multiples componentes (webserver, scheduler, metadata DB) que necesitan coordinarse. Docker Compose permite levantar todo con un solo comando.

### Arquitectura en Docker

```
docker-compose.yml

  +---------------------------------------------------+
  |  Docker Network: airflow-network                   |
  |                                                    |
  |  +----------------+     +---------------------+   |
  |  | postgres-airflow|     | postgres-weather    |   |
  |  | (metadata DB)  |     | (datos del proyecto)|   |
  |  | Port: 5432     |     | Port: 5433          |   |
  |  +----------------+     +---------------------+   |
  |                                                    |
  |  +----------------+     +---------------------+   |
  |  | airflow-init   |     | airflow-webserver   |   |
  |  | (setup inicial)|     | Port: 8080          |   |
  |  +----------------+     +---------------------+   |
  |                                                    |
  |  +---------------------+                           |
  |  | airflow-scheduler   |                           |
  |  | (ejecuta DAGs)      |                           |
  |  +---------------------+                           |
  |                                                    |
  +---------------------------------------------------+

  Volumenes:
    ./dags    -> /opt/airflow/dags     (DAGs del proyecto)
    ./logs    -> /opt/airflow/logs     (logs de ejecucion)
    ./sql     -> /docker-entrypoint-initdb.d  (init BD weather)
```

### Componentes del docker-compose

| Servicio | Imagen | Proposito |
|----------|--------|-----------|
| `postgres-airflow` | postgres:15 | Metadata DB de Airflow |
| `postgres-weather` | postgres:15 | BD de datos del proyecto |
| `airflow-init` | custom | Inicializa BD, crea usuario admin |
| `airflow-webserver` | custom | UI web en puerto 8080 |
| `airflow-scheduler` | custom | Ejecuta los DAGs segun schedule |

### Imagen custom (Dockerfile)

```dockerfile
FROM apache/airflow:2.9.0-python3.11

# Instalar dependencias del proyecto
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
```

Necesitamos imagen custom porque la imagen base de Airflow no incluye nuestras dependencias (requests, pandas, etc.).

### Variables de entorno clave

```
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres-airflow/airflow
AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags
AIRFLOW__CORE__LOAD_EXAMPLES=false
AIRFLOW__WEBSERVER__EXPOSE_CONFIG=true
```

### Aplicacion en este proyecto

Un `docker compose up` levantara toda la infraestructura. El usuario solo necesita Docker instalado. Los DAGs se montan como volumen, asi que cualquier cambio en el codigo se refleja sin reconstruir la imagen.

---

## 10. Task Dependencies y Trigger Rules

### Definir dependencias

Airflow ofrece varias formas de definir el orden de ejecucion:

```python
# Forma 1: Operador bitshift (la mas comun y legible)
extract >> transform >> load

# Forma 2: Cadena con chain()
from airflow.models.baseoperator import chain
chain(extract, validate, transform, load, quality_check)

# Forma 3: set_upstream / set_downstream
transform.set_upstream(extract)
load.set_upstream(transform)

# Dependencias complejas
#   A -> C
#   B -> C  (C espera a que A y B terminen)
[task_a, task_b] >> task_c

# Fan-out (una tarea dispara varias)
#   A -> B
#   A -> C
task_a >> [task_b, task_c]
```

### Trigger Rules

Las trigger rules definen **bajo que condiciones** una tarea se ejecuta, basandose en el estado de sus tareas upstream (las que estan antes).

| Trigger Rule | Se ejecuta cuando... |
|-------------|---------------------|
| `all_success` | **Todas** las upstream fueron exitosas (DEFAULT) |
| `all_failed` | Todas las upstream fallaron |
| `all_done` | Todas las upstream terminaron (sin importar estado) |
| `one_success` | Al menos una upstream fue exitosa |
| `one_failed` | Al menos una upstream fallo |
| `none_failed` | Ninguna upstream fallo (pueden estar skipped) |

```python
from airflow.utils.trigger_rule import TriggerRule

# Esta tarea se ejecuta siempre, incluso si alguna upstream fallo
log_result = PythonOperator(
    task_id='log_dag_result',
    python_callable=log_function,
    trigger_rule=TriggerRule.ALL_DONE,  # Se ejecuta pase lo que pase
)

extract >> transform >> load >> quality_check
[load, quality_check] >> log_result  # log_result siempre corre
```

### Aplicacion en este proyecto

```
check_api >> extract >> validate >> transform >> load >> quality_check

Trigger rules:
  - check_api a quality_check: all_success (default)
  - Podriamos agregar una tarea de logging final con ALL_DONE
    para registrar en dag_runs_log incluso si el DAG falla
```

---

## Resumen: Conceptos clave para este proyecto

| Concepto | Importancia para el proyecto |
|----------|------------------------------|
| Airflow como orquestador | Es la herramienta central del proyecto |
| Arquitectura (scheduler, executor, DB) | Entender que pasa cuando el DAG se ejecuta |
| DAGs y tareas | Definir nuestro pipeline como codigo |
| PythonOperator + Sensors | Los operadores que usaremos |
| XComs | Como pasar datos entre extract, transform y load |
| Connections | Manejar credenciales de PostgreSQL de forma segura |
| Execution date | Clave para que el backfill funcione |
| Backfill + idempotencia | Cargar datos historicos sin duplicados |
| Docker Compose | Levantar toda la infra con un comando |
| Dependencies + trigger rules | Controlar el flujo del pipeline |
