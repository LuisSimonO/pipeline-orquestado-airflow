"""Tests para el modulo de extraccion."""

import unittest
from unittest.mock import patch, MagicMock
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from utils.extract import extract_weather_data, check_api_availability


class TestCheckApiAvailability(unittest.TestCase):
    """Tests para la verificacion de disponibilidad de la API."""

    @patch("utils.extract.requests.get")
    def test_api_available(self, mock_get):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.raise_for_status = MagicMock()
        mock_get.return_value = mock_response

        check_api_availability()
        mock_get.assert_called_once()

    @patch("utils.extract.requests.get")
    def test_api_unavailable_raises(self, mock_get):
        from requests.exceptions import HTTPError

        mock_response = MagicMock()
        mock_response.raise_for_status.side_effect = HTTPError("503 Service Unavailable")
        mock_get.return_value = mock_response

        with self.assertRaises(HTTPError):
            check_api_availability()


class TestExtractWeatherData(unittest.TestCase):
    """Tests para la extraccion de datos meteorologicos."""

    @patch("utils.extract.requests.get")
    def test_extract_returns_all_cities(self, mock_get):
        def make_response(*args, **kwargs):
            resp = MagicMock()
            resp.status_code = 200
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {
                "daily": {
                    "time": ["2025-01-15"],
                    "temperature_2m_max": [25.0],
                    "temperature_2m_min": [15.0],
                }
            }
            return resp

        mock_get.side_effect = make_response

        result = extract_weather_data("2025-01-15")

        self.assertEqual(len(result), 10)
        self.assertEqual(result[0]["_city_name"], "Buenos Aires")
        self.assertIn("daily", result[0])

    @patch("utils.extract.requests.get")
    def test_extract_passes_correct_date(self, mock_get):
        mock_response = MagicMock()
        mock_response.json.return_value = {"daily": {"time": ["2025-03-01"]}}
        mock_response.raise_for_status = MagicMock()
        mock_get.return_value = mock_response

        extract_weather_data("2025-03-01")

        call_args = mock_get.call_args
        self.assertEqual(call_args.kwargs["params"]["start_date"], "2025-03-01")
        self.assertEqual(call_args.kwargs["params"]["end_date"], "2025-03-01")

    @patch("utils.extract.requests.get")
    def test_extract_http_error_raises(self, mock_get):
        from requests.exceptions import HTTPError

        mock_response = MagicMock()
        mock_response.raise_for_status.side_effect = HTTPError("500")
        mock_get.return_value = mock_response

        with self.assertRaises(HTTPError):
            extract_weather_data("2025-01-15")


if __name__ == "__main__":
    unittest.main()
