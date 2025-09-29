import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark_session():
    """
    Create a Spark session for testing
    """
    spark = SparkSession.builder \
        .appName("InformaticaMigrationTests") \
        .master("local[2]") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    yield spark
    
    spark.stop()

@pytest.fixture(scope="session")
def sample_xml_paths():
    """
    Provide paths to sample XML files for testing
    """
    import os
    base_path = os.path.join(os.path.dirname(__file__), '..', '..', 'sample_data')
    return {
        'employees': os.path.join(base_path, 'employees.xml'),
        'hr': os.path.join(base_path, 'HR.xml')
    }
