import pytest
from pyspark.sql.types import *
from pyspark.sql import SparkSession
import os

try:
    from src.silver_tools import silverLayer
except ImportError:
    import os
    import sys
    current_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(current_dir)
    if project_root not in sys.path:
        sys.path.insert(0, project_root)
from src.silver_tools import silverLayer

@pytest.fixture(scope="session")
def spark():
    active = SparkSession.getActiveSession()
    if active is not None:
        yield active
        return

    if os.getenv("SPARK_REMOTE"):
        session = SparkSession.builder.appName("silver-unit-tests").getOrCreate()
    else:
        session = (
            SparkSession.builder
            .master(os.getenv("SPARK_MASTER", "local[1]"))
            .appName("silver-unit-tests")
            .getOrCreate()
        )
    yield session
    session.stop()

@pytest.fixture(scope="session")
def get_class_object():
    return silverLayer(table_name="test_table",
                       file_path="file_path",
                       keys=["order_id"],
                       schema_details={"order_id": "int",
                                    "qty": "int",
                                    "amount": "int",
                                    "order_date": "date",
                                    "_sk": "int"})

# same table with a composite key, like the fact tables
@pytest.fixture(scope="session")
def get_composite_key_object():
    return silverLayer(table_name="test_table",
                       file_path="file_path",
                       keys=["order_id", "qty"],
                       schema_details={"order_id": "int",
                                    "qty": "int",
                                    "amount": "int",
                                    "order_date": "date",
                                    "_sk": "int"})

@pytest.fixture(scope="session")
def get_schema():
    return StructType([
        StructField("order_id", IntegerType(), True),
        StructField("qty", IntegerType(), True),
        StructField("amount", IntegerType(), True),
        StructField("order_date", DateType(), True),
        StructField("_sk", IntegerType(), True)
    ])

# same columns as get_schema before casting, with qty still a string
@pytest.fixture(scope="session")
def get_raw_schema():
    return StructType([
        StructField("order_id", IntegerType(), True),
        StructField("qty", StringType(), True),
        StructField("amount", IntegerType(), True),
        StructField("order_date", DateType(), True),
        StructField("_file_name", StringType(), True),
        StructField("_rescued_data", StringType(), True),
        StructField("_sk", IntegerType(), True)
    ])
