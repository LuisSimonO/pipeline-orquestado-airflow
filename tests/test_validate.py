"""Tests para el modulo de validacion."""

import unittest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from utils.validate import validate_extracted_data


class TestValidateExtractedData(unittest.TestCase):
    """Tests para las validaciones de datos extraidos."""

    def _make_valid_entry(self, city="Buenos Aires"):
        return {
            "_city_name": city,
            "daily": {
                "time": ["2025-01-15"],
                "temperature_2m_max": [30.0],
                "temperature_2m_min": [18.0],
                "precipitation_sum": [5.0],
                "wind_speed_10m_max": [20.0],
                "weather_code": [3],
                "sunrise": ["2025-01-15T06:45"],
                "sunset": ["2025-01-15T20:10"],
            },
        }

    def test_valid_data_passes(self):
        data = [self._make_valid_entry()]
        result = validate_extracted_data(data)
        self.assertEqual(len(result), 1)

    def test_empty_data_raises(self):
        with self.assertRaises(ValueError) as ctx:
            validate_extracted_data([])
        self.assertIn("No se recibieron datos", str(ctx.exception))

    def test_missing_daily_key_raises(self):
        data = [{"_city_name": "Test"}]
        with self.assertRaises(ValueError) as ctx:
            validate_extracted_data(data)
        self.assertIn("falta la clave 'daily'", str(ctx.exception))

    def test_missing_required_field_raises(self):
        entry = self._make_valid_entry()
        del entry["daily"]["temperature_2m_max"]
        with self.assertRaises(ValueError):
            validate_extracted_data([entry])

    def test_temperature_out_of_range_raises(self):
        entry = self._make_valid_entry()
        entry["daily"]["temperature_2m_max"] = [100.0]
        with self.assertRaises(ValueError) as ctx:
            validate_extracted_data([entry])
        self.assertIn("fuera de rango", str(ctx.exception))

    def test_null_field_value_raises(self):
        entry = self._make_valid_entry()
        entry["daily"]["weather_code"] = [None]
        with self.assertRaises(ValueError) as ctx:
            validate_extracted_data([entry])
        self.assertIn("vacio o nulo", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
