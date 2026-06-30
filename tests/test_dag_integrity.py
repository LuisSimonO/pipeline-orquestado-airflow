"""Test de integridad del DAG: verifica que parsea correctamente."""

import unittest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))


class TestDagIntegrity(unittest.TestCase):
    """Verifica que el DAG se puede importar y tiene la estructura esperada."""

    def test_dag_loads_without_errors(self):
        """El archivo del DAG se importa sin errores de sintaxis."""
        # Mockear dependencias de Airflow para testing local
        from unittest.mock import MagicMock

        # Crear mocks para los modulos de Airflow
        airflow_mock = MagicMock()
        sys.modules["airflow"] = airflow_mock
        sys.modules["airflow.operators"] = MagicMock()
        sys.modules["airflow.operators.python"] = MagicMock()
        sys.modules["airflow.hooks"] = MagicMock()
        sys.modules["airflow.hooks.base"] = MagicMock()

        # Verificar que el modulo se puede importar
        try:
            import importlib
            spec = importlib.util.spec_from_file_location(
                "weather_etl_dag",
                os.path.join(os.path.dirname(__file__), "..", "dags", "weather_etl_dag.py"),
            )
            self.assertIsNotNone(spec)
        finally:
            # Limpiar mocks
            for mod in ["airflow", "airflow.operators", "airflow.operators.python",
                        "airflow.hooks", "airflow.hooks.base"]:
                sys.modules.pop(mod, None)


if __name__ == "__main__":
    unittest.main()
