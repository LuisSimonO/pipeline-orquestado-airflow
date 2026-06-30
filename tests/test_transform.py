"""Tests para el modulo de transformacion."""

import unittest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from utils.transform import transform_weather_data, _extract_time


class TestTransformWeatherData(unittest.TestCase):
    """Tests para la transformacion de datos."""

    def _make_raw_entry(self, city="Buenos Aires", lat=-34.61, lon=-58.38, **overrides):
        base = {
            "_city_name": city,
            "_latitude": lat,
            "_longitude": lon,
            "daily": {
                "time": ["2025-01-15"],
                "temperature_2m_max": [30.5],
                "temperature_2m_min": [18.2],
                "precipitation_sum": [5.3],
                "wind_speed_10m_max": [25.0],
                "weather_code": [3],
                "sunrise": ["2025-01-15T06:45"],
                "sunset": ["2025-01-15T20:10"],
                "uv_index_max": [8.5],
                "relative_humidity_2m_mean": [65.0],
            },
        }
        base["daily"].update(overrides)
        return base

    def test_transform_single_city(self):
        raw = [self._make_raw_entry()]
        result = transform_weather_data(raw)

        self.assertEqual(len(result), 1)
        record = result[0]
        self.assertEqual(record["city_name"], "Buenos Aires")
        self.assertEqual(record["date"], "2025-01-15")
        self.assertEqual(record["temp_max_c"], 30.5)
        self.assertEqual(record["sunrise"], "06:45")
        self.assertEqual(record["sunset"], "20:10")

    def test_transform_multiple_cities(self):
        raw = [
            self._make_raw_entry(city="Buenos Aires"),
            self._make_raw_entry(city="Lima", lat=-12.04, lon=-77.03),
        ]
        result = transform_weather_data(raw)
        self.assertEqual(len(result), 2)
        cities = {r["city_name"] for r in result}
        self.assertEqual(cities, {"Buenos Aires", "Lima"})

    def test_negative_precipitation_clipped_to_zero(self):
        raw = [self._make_raw_entry(precipitation_sum=[-1.0])]
        result = transform_weather_data(raw)
        self.assertEqual(result[0]["precipitation_mm"], 0.0)

    def test_negative_windspeed_clipped_to_zero(self):
        raw = [self._make_raw_entry(wind_speed_10m_max=[-5.0])]
        result = transform_weather_data(raw)
        self.assertEqual(result[0]["windspeed_max_kmh"], 0.0)

    def test_none_values_handled(self):
        raw = [self._make_raw_entry(
            temperature_2m_max=[None],
            uv_index_max=[None],
        )]
        result = transform_weather_data(raw)
        self.assertIsNone(result[0]["temp_max_c"])
        self.assertIsNone(result[0]["uv_index_max"])


class TestExtractTime(unittest.TestCase):
    """Tests para la funcion auxiliar _extract_time."""

    def test_valid_iso_datetime(self):
        self.assertEqual(_extract_time("2025-01-15T08:03"), "08:03")

    def test_none_returns_none(self):
        self.assertIsNone(_extract_time(None))

    def test_no_T_returns_none(self):
        self.assertIsNone(_extract_time("2025-01-15"))


if __name__ == "__main__":
    unittest.main()
