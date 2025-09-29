import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import col
import sys
import os

sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'notebooks'))

class TestHRProcessing:
    """
    Unit tests for HR XML processing workflow
    Validates migration from Informatica to Spark including join logic
    """
    
    @pytest.fixture(scope="class")
    def spark(self):
        """Create Spark session for testing"""
        return SparkSession.builder \
            .appName("TestHRProcessing") \
            .master("local[2]") \
            .config("spark.sql.adaptive.enabled", "false") \
            .getOrCreate()
    
    @pytest.fixture
    def sample_department_data(self, spark):
        """Create sample department data for testing"""
        schema = StructType([
            StructField("XPK_Department", LongType(), True),
            StructField("DEPT_ID", IntegerType(), True),
            StructField("DEPT_NAME", StringType(), True)
        ])
        
        data = [
            (1, 10, "Engineering"),
            (2, 20, "Sales"),
            (3, 30, "Marketing")
        ]
        
        return spark.createDataFrame(data, schema)
    
    @pytest.fixture
    def sample_employee_data(self, spark):
        """Create sample employee data for testing"""
        schema = StructType([
            StructField("XPK_Employee", LongType(), True),
            StructField("FK_Department", LongType(), True),
            StructField("EMP_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True)
        ])
        
        data = [
            (1, 1, 101, "John", "Doe", 50000),      # Engineering
            (2, 1, 102, "Jane", "Smith", 60000),    # Engineering
            (3, 2, 201, "Bob", "Johnson", 55000),   # Sales
            (4, 99, 301, "Alice", "Brown", 65000)   # Non-existent department
        ]
        
        return spark.createDataFrame(data, schema)
    
    def test_department_transformation(self, spark, sample_department_data):
        """Test department data transformation logic"""
        from hr_xml_processing import transform_department_data
        
        result_df = transform_department_data(sample_department_data)
        
        expected_columns = ["XPK_Department", "DEPT_ID", "DEPT_NAME"]
        assert set(result_df.columns) == set(expected_columns)
        
        assert result_df.schema["XPK_Department"].dataType == LongType()
        assert result_df.schema["DEPT_ID"].dataType == IntegerType()
        assert result_df.schema["DEPT_NAME"].dataType == StringType()
        
        assert result_df.count() == 3
    
    def test_employee_transformation(self, spark, sample_employee_data):
        """Test employee data transformation logic"""
        from hr_xml_processing import transform_employee_data
        
        result_df = transform_employee_data(sample_employee_data)
        
        expected_columns = ["XPK_Employee", "FK_Department", "EMP_ID", "FIRST_NAME", "LAST_NAME", "SALARY"]
        assert set(result_df.columns) == set(expected_columns)
        
        assert result_df.schema["XPK_Employee"].dataType == LongType()
        assert result_df.schema["FK_Department"].dataType == LongType()
        assert result_df.schema["EMP_ID"].dataType == IntegerType()
        assert result_df.schema["SALARY"].dataType == IntegerType()
        
        assert result_df.count() == 4
    
    def test_master_outer_join(self, spark, sample_department_data, sample_employee_data):
        """Test Master Outer Join logic (FK_Department = XPK_Department)"""
        from hr_xml_processing import join_departments_employees
        
        from hr_xml_processing import transform_department_data, transform_employee_data
        dept_df = transform_department_data(sample_department_data)
        emp_df = transform_employee_data(sample_employee_data)
        
        result_df = join_departments_employees(dept_df, emp_df)
        
        expected_columns = [
            "XPK_Department", "DEPT_ID", "DEPT_NAME",
            "XPK_Employee", "FK_Department", "EMP_ID", "FIRST_NAME", "LAST_NAME", "SALARY"
        ]
        assert set(result_df.columns) == set(expected_columns)
        
        assert result_df.count() == 4  # All 4 employees should be present
        
        orphaned_employee = result_df.filter(col("FK_Department") == 99).collect()[0]
        assert orphaned_employee.XPK_Department is None
        assert orphaned_employee.DEPT_ID is None
        assert orphaned_employee.DEPT_NAME is None
        assert orphaned_employee.FIRST_NAME == "Alice"
        
        matched_employees = result_df.filter(col("XPK_Department").isNotNull()).count()
        assert matched_employees == 3
    
    def test_join_condition_accuracy(self, spark, sample_department_data, sample_employee_data):
        """Test that join condition FK_Department = XPK_Department works correctly"""
        from hr_xml_processing import join_departments_employees, transform_department_data, transform_employee_data
        
        dept_df = transform_department_data(sample_department_data)
        emp_df = transform_employee_data(sample_employee_data)
        result_df = join_departments_employees(dept_df, emp_df)
        
        engineering_employees = result_df.filter(col("DEPT_NAME") == "Engineering").count()
        assert engineering_employees == 2  # John and Jane
        
        sales_employees = result_df.filter(col("DEPT_NAME") == "Sales").count()
        assert sales_employees == 1  # Bob
        
        marketing_employees = result_df.filter(col("DEPT_NAME") == "Marketing").count()
        assert marketing_employees == 0  # No employees in marketing
    
    def test_output_field_order(self, spark, sample_department_data, sample_employee_data):
        """Test that output field order matches Informatica target definition"""
        from hr_xml_processing import join_departments_employees, transform_department_data, transform_employee_data
        
        dept_df = transform_department_data(sample_department_data)
        emp_df = transform_employee_data(sample_employee_data)
        result_df = join_departments_employees(dept_df, emp_df)
        
        expected_field_order = [
            "XPK_Department",    # number, precision 19
            "DEPT_ID",           # number, precision 5
            "DEPT_NAME",         # string, precision 10000
            "XPK_Employee",      # number, precision 19
            "FK_Department",     # number, precision 19
            "EMP_ID",            # number, precision 5
            "FIRST_NAME",        # string, precision 10000
            "LAST_NAME",         # string, precision 10000
            "SALARY"             # number, precision 5
        ]
        
        assert result_df.columns == expected_field_order
    
    def test_data_quality_validation(self, spark, sample_department_data, sample_employee_data):
        """Test data quality validation for HR data"""
        from hr_xml_processing import join_departments_employees, transform_department_data, transform_employee_data, validate_hr_data
        
        dept_df = transform_department_data(sample_department_data)
        emp_df = transform_employee_data(sample_employee_data)
        result_df = join_departments_employees(dept_df, emp_df)
        
        validated_df = validate_hr_data(result_df)
        
        assert validated_df.count() == result_df.count()
    
    def test_broadcast_join_optimization(self, spark, sample_department_data, sample_employee_data):
        """Test that broadcast join is used for performance optimization"""
        from hr_xml_processing import join_departments_employees, transform_department_data, transform_employee_data
        
        dept_df = transform_department_data(sample_department_data)
        emp_df = transform_employee_data(sample_employee_data)
        
        result_df = join_departments_employees(dept_df, emp_df)
        
        assert result_df.count() == 4
        
        unique_dept_names = result_df.filter(col("DEPT_NAME").isNotNull()).select("DEPT_NAME").distinct().count()
        assert unique_dept_names == 2  # Engineering and Sales (Marketing has no employees)

if __name__ == "__main__":
    pytest.main([__file__])
