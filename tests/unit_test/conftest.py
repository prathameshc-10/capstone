import os
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    # 1. Databricks Notebook / Serverless / Spark Connect:
    #    Do NOT pass .master(...) and do NOT stop the shared session.
    if (
        os.environ.get("SPARK_REMOTE")
        or os.environ.get("SPARK_CONNECT_MODE_ENABLED")
        or os.environ.get("DATABRICKS_RUNTIME_VERSION")
    ):
        session = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        yield session
        return

    active = SparkSession.getActiveSession()
    if active is not None:
        yield active
        return

    # 2. Local PySpark (laptop / CI)
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("maven-market-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()