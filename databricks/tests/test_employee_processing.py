import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import col
import sys
import os

sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'notebooks'))

class TestEmployeeProcessing:
    """
    Unit tests for employee XML processing workflow
    Validates migration from Informatica to Spark
    """
    
    @pytest.fixture(scope="class")
    def spark(self):
        """Create Spark session for testing"""
        return SparkSession.builder \
            .appName("TestEmployeeProcessing") \
            .master("local[2]") \
            .config("spark.sql.adaptive.enabled", "false") \
            .getOrCreate()
    
    @pytest.fixture
    def sample_employee_data(self, spark):
        """Create sample employee data for testing"""
        schema = StructType([
            StructField("EMPLOYEE_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True),
            StructField("DEPARTMENT_ID", IntegerType(), True)
        ])
        
        data = [
            (1, "John", "Doe", 50000, 10),
            (2, "Jane", "Smith", 60000, 20),
            (3, "Bob", "Johnson", 55000, 10),
            (4, "Alice", "Brown", 65000, 30)
        ]
        
        return spark.createDataFrame(data, schema)
    
    def test_transform_employee_data(self, spark, sample_employee_data):
        """Test employee data transformation logic"""
        from employee_xml_processing import transform_employee_data
        
        result_df = transform_employee_data(sample_employee_data)
        
        expected_columns = ["XPK_employee", "FK_employees", "EMPLOYEE_ID", "FIRST_NAME", "LAST_NAME", "SALARY", "DEPARTMENT_ID"]
        assert set(result_df.columns) == set(expected_columns)
        
        assert result_df.schema["EMPLOYEE_ID"].dataType == IntegerType()
        assert result_df.schema["FIRST_NAME"].dataType == StringType()
        assert result_df.schema["SALARY"].dataType == IntegerType()
        
        assert result_df.count() == 4
        
        surrogate_keys = result_df.select("XPK_employee").collect()
        assert len(set([row.XPK_employee for row in surrogate_keys])) == 4  # All unique
    
    def test_data_validation(self, spark):
        """Test data validation logic"""
        schema = StructType([
            StructField("EMPLOYEE_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True),
            StructField("DEPARTMENT_ID", IntegerType(), True)
        ])
        
        data = [
            (1, "John", "Doe", 50000, 10),
            (None, "Jane", "Smith", 60000, 20),  # Invalid: null EMPLOYEE_ID
            (3, "Bob", "Johnson", 55000, 10)
        ]
        
        test_df = spark.createDataFrame(data, schema)
        
        from employee_xml_processing import transform_employee_data
        result_df = transform_employee_data(test_df)
        
        assert result_df.count() == 2
        
        null_count = result_df.filter(col("EMPLOYEE_ID").isNull()).count()
        assert null_count == 0
    
    def test_csv_output_schema(self, spark, sample_employee_data):
        """Test CSV output schema matches Informatica target definition"""
        from employee_xml_processing import transform_employee_data
        
        result_df = transform_employee_data(sample_employee_data)
        
        expected_fields = [
            "XPK_employee",      # number, precision 19
            "FK_employees",      # number, precision 19  
            "EMPLOYEE_ID",       # number, precision 5
            "FIRST_NAME",        # string, precision 10000
            "LAST_NAME",         # string, precision 10000
            "SALARY",            # number, precision 5
            "DEPARTMENT_ID"      # number, precision 5
        ]
        
        assert result_df.columns == expected_fields
    
    def test_performance_caching(self, spark, sample_employee_data):
        """Test that caching is applied for performance"""
        from employee_xml_processing import transform_employee_data
        
        result_df = transform_employee_data(sample_employee_data)
        result_df.cache()
        
        count1 = result_df.count()
        count2 = result_df.count()
        
        assert count1 == count2 == 4
        
        result_df.unpersist()

if __name__ == "__main__":
    pytest.main([__file__])
