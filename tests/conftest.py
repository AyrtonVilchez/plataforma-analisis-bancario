import pytest


@pytest.fixture(scope="session")
def spark_session():
    """
    Reutiliza el SparkSession global proporcionado por Databricks.
    """

    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()

    if session is None:
        raise RuntimeError(
            "No active SparkSession found. "
            "Tests must run inside Databricks."
        )

    return session