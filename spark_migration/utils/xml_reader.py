from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import logging

logger = logging.getLogger(__name__)

class XMLReader:
    def __init__(self, spark: SparkSession):
        self.spark = spark
    
    def read_employee_xml(self, file_path: str):
        """
        Read simple employee XML structure based on Informatica employees.xml schema
        Schema: employees/employee with EMPLOYEE_ID, FIRST_NAME, LAST_NAME, SALARY, DEPARTMENT_ID
        """
        try:
            df = self.spark.read \
                .format("xml") \
                .option("rootTag", "employees") \
                .option("rowTag", "employee") \
                .option("charset", "UTF-8") \
                .load(file_path)
            
            logger.info(f"Successfully read employee XML from {file_path}")
            return df
            
        except Exception as e:
            logger.error(f"Error reading employee XML from {file_path}: {str(e)}")
            raise
    
    def read_hr_xml(self, file_path: str):
        """
        Read hierarchical HR XML structure based on Informatica hr.xml schema
        Schema: HR/Departments/Department with nested Employees/Employee
        """
        try:
            dept_df = self.spark.read \
                .format("xml") \
                .option("rootTag", "HR") \
                .option("rowTag", "Department") \
                .option("charset", "UTF-8") \
                .load(file_path) \
                .select("DEPT_ID", "DEPT_NAME")
            
            emp_df = self.spark.read \
                .format("xml") \
                .option("rootTag", "HR") \
                .option("rowTag", "Employee") \
                .option("charset", "UTF-8") \
                .load(file_path) \
                .select("EMP_ID", "FIRST_NAME", "LAST_NAME", "SALARY")
            
            logger.info(f"Successfully read HR XML from {file_path}")
            return dept_df, emp_df
            
        except Exception as e:
            logger.error(f"Error reading HR XML from {file_path}: {str(e)}")
            raise
    
    def validate_xml_schema(self, df, expected_columns):
        """Validate that the DataFrame has expected columns"""
        actual_columns = set(df.columns)
        expected_columns = set(expected_columns)
        
        if not expected_columns.issubset(actual_columns):
            missing_columns = expected_columns - actual_columns
            raise ValueError(f"Missing expected columns: {missing_columns}")
        
        return True
