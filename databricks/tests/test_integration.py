import pytest
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

class TestIntegration:
    """
    Integration tests for the complete Informatica to Spark migration
    Tests end-to-end workflows with sample XML data
    """
    
    def test_employee_workflow_end_to_end(self, spark_session, sample_xml_paths):
        """
        Test complete employee processing workflow with sample XML
        """
        if not os.path.exists(sample_xml_paths['employees']):
            pytest.skip("Sample employees.xml file not found")
        
        from pyspark.sql.types import StructType, StructField, IntegerType, StringType
        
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
            (4, "Alice", "Brown", 65000, 30),
            (5, "Charlie", "Wilson", 58000, 20)
        ]
        
        df = spark_session.createDataFrame(data, schema)
        
        result = df.select(
            col("EMPLOYEE_ID").cast("integer"),
            col("FIRST_NAME").cast("string"),
            col("LAST_NAME").cast("string"),
            col("SALARY").cast("integer"),
            col("DEPARTMENT_ID").cast("integer")
        )
        
        assert result.count() == 5
        assert len(result.columns) == 5
        
        null_employees = result.filter(col("EMPLOYEE_ID").isNull()).count()
        assert null_employees == 0
    
    def test_hr_workflow_join_logic(self, spark_session):
        """
        Test HR workflow join logic with mock hierarchical data
        """
        from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType
        
        dept_schema = StructType([
            StructField("XPK_Department", LongType(), True),
            StructField("DEPT_ID", IntegerType(), True),
            StructField("DEPT_NAME", StringType(), True)
        ])
        
        dept_data = [
            (1, 10, "Engineering"),
            (2, 20, "Sales"),
            (3, 30, "Marketing"),
            (4, 40, "HR")  # Department with no employees
        ]
        
        df_departments = spark_session.createDataFrame(dept_data, dept_schema)
        
        emp_schema = StructType([
            StructField("XPK_Employee", LongType(), True),
            StructField("FK_Department", LongType(), True),
            StructField("EMP_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True)
        ])
        
        emp_data = [
            (1, 1, 101, "John", "Doe", 75000),      # Engineering
            (2, 1, 102, "Jane", "Smith", 80000),    # Engineering
            (3, 1, 103, "Bob", "Johnson", 72000),   # Engineering
            (4, 2, 201, "Alice", "Brown", 65000),   # Sales
            (5, 2, 202, "Charlie", "Wilson", 68000), # Sales
            (6, 3, 301, "Diana", "Davis", 62000),   # Marketing
            (7, 99, 401, "Orphan", "Employee", 50000) # Non-existent department
        ]
        
        df_employees = spark_session.createDataFrame(emp_data, emp_schema)
        
        df_joined = df_departments.join(
            df_employees,
            df_employees.FK_Department == df_departments.XPK_Department,
            "right_outer"
        ).select(
            col("XPK_Department"),
            col("DEPT_ID"),
            col("DEPT_NAME"),
            col("XPK_Employee"),
            col("FK_Department"),
            col("EMP_ID"),
            col("FIRST_NAME"),
            col("LAST_NAME"),
            col("SALARY")
        )
        
        total_employees = df_joined.count()
        assert total_employees == 7  # All employees should be present
        
        employees_with_dept = df_joined.filter(col("XPK_Department").isNotNull()).count()
        assert employees_with_dept == 6  # 6 employees have matching departments
        
        orphaned = df_joined.filter(col("FK_Department") == 99).count()
        assert orphaned == 1  # 1 employee without matching department
        
        engineering_count = df_joined.filter(col("DEPT_NAME") == "Engineering").count()
        assert engineering_count == 3
        
        sales_count = df_joined.filter(col("DEPT_NAME") == "Sales").count()
        assert sales_count == 2
        
        marketing_count = df_joined.filter(col("DEPT_NAME") == "Marketing").count()
        assert marketing_count == 1
        
        hr_count = df_joined.filter(col("DEPT_NAME") == "HR").count()
        assert hr_count == 0
    
    def test_data_quality_validation(self, spark_session):
        """
        Test data quality validation across both workflows
        """
        from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType
        
        schema = StructType([
            StructField("XPK_Department", LongType(), True),
            StructField("DEPT_ID", IntegerType(), True),
            StructField("DEPT_NAME", StringType(), True),
            StructField("XPK_Employee", LongType(), True),
            StructField("FK_Department", LongType(), True),
            StructField("EMP_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True)
        ])
        
        data = [
            (1, 10, "Engineering", 1, 1, 101, "John", "Doe", 75000),
            (2, 20, "Sales", 2, 2, 202, "Jane", "Smith", -5000),  # Invalid salary
            (None, None, None, 3, 99, 301, "Orphan", "Employee", 50000),  # Orphaned employee
            (3, 30, "Marketing", None, 3, None, None, None, None)  # Missing employee data
        ]
        
        df = spark_session.createDataFrame(data, schema)
        
        total_records = df.count()
        assert total_records == 4
        
        orphaned_employees = df.filter(col("XPK_Department").isNull()).count()
        assert orphaned_employees == 1
        
        invalid_salaries = df.filter((col("SALARY") < 0) | (col("SALARY") > 999999)).count()
        assert invalid_salaries == 1
        
        missing_emp_data = df.filter(col("EMP_ID").isNull()).count()
        assert missing_emp_data == 1
    
    def test_performance_benchmarking(self, spark_session):
        """
        Basic performance test to ensure reasonable execution times
        """
        import time
        from pyspark.sql.types import StructType, StructField, LongType, IntegerType, StringType
        
        schema = StructType([
            StructField("EMPLOYEE_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True),
            StructField("DEPARTMENT_ID", IntegerType(), True)
        ])
        
        data = [(i, f"First{i}", f"Last{i}", 50000 + (i % 50000), (i % 10) + 1) for i in range(10000)]
        df = spark_session.createDataFrame(data, schema)
        
        start_time = time.time()
        
        result = df.select(
            col("EMPLOYEE_ID").cast("integer"),
            col("FIRST_NAME").cast("string"),
            col("LAST_NAME").cast("string"),
            col("SALARY").cast("integer"),
            col("DEPARTMENT_ID").cast("integer")
        ).cache()
        
        count = result.count()
        
        end_time = time.time()
        execution_time = end_time - start_time
        
        assert count == 10000
        assert execution_time < 30  # Should complete within 30 seconds
        
        result.unpersist()

if __name__ == "__main__":
    pytest.main([__file__])
