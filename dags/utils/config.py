"""Configuracion de ciudades y parametros de la API Open-Meteo."""

CITIES = [
    {"name": "Buenos Aires", "latitude": -34.61, "longitude": -58.38},
    {"name": "Santiago", "latitude": -33.45, "longitude": -70.65},
    {"name": "Lima", "latitude": -12.04, "longitude": -77.03},
    {"name": "Bogota", "latitude": 4.71, "longitude": -74.07},
    {"name": "Ciudad de Mexico", "latitude": 19.43, "longitude": -99.13},
    {"name": "Madrid", "latitude": 40.42, "longitude": -3.70},
    {"name": "Sao Paulo", "latitude": -23.55, "longitude": -46.63},
    {"name": "Montevideo", "latitude": -34.88, "longitude": -56.16},
    {"name": "Quito", "latitude": -0.18, "longitude": -78.47},
    {"name": "San Jose", "latitude": 9.93, "longitude": -84.08},
]

API_BASE_URL = "https://archive-api.open-meteo.com/v1/archive"

DAILY_PARAMS = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "wind_speed_10m_max",
    "weather_code",
    "sunrise",
    "sunset",
    "uv_index_max",
    "relative_humidity_2m_mean",
]
