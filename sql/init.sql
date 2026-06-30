-- Schema del proyecto: Pipeline Orquestado con Airflow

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

-- Indices
CREATE INDEX IF NOT EXISTS idx_daily_weather_date ON daily_weather(date);
CREATE INDEX IF NOT EXISTS idx_daily_weather_city_date ON daily_weather(city_id, date);
CREATE INDEX IF NOT EXISTS idx_dag_runs_log_dag_date ON dag_runs_log(dag_id, execution_date);

-- Seed de ciudades
INSERT INTO cities (name, country, latitude, longitude, timezone) VALUES
    ('Buenos Aires', 'Argentina', -34.6100, -58.3800, 'America/Argentina/Buenos_Aires'),
    ('Santiago', 'Chile', -33.4500, -70.6500, 'America/Santiago'),
    ('Lima', 'Peru', -12.0400, -77.0300, 'America/Lima'),
    ('Bogota', 'Colombia', 4.7100, -74.0700, 'America/Bogota'),
    ('Ciudad de Mexico', 'Mexico', 19.4300, -99.1300, 'America/Mexico_City'),
    ('Madrid', 'Espana', 40.4200, -3.7000, 'Europe/Madrid'),
    ('Sao Paulo', 'Brasil', -23.5500, -46.6300, 'America/Sao_Paulo'),
    ('Montevideo', 'Uruguay', -34.8800, -56.1600, 'America/Montevideo'),
    ('Quito', 'Ecuador', -0.1800, -78.4700, 'America/Guayaquil'),
    ('San Jose', 'Costa Rica', 9.9300, -84.0800, 'America/Costa_Rica')
ON CONFLICT (latitude, longitude) DO NOTHING;
