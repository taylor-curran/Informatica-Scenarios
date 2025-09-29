import unittest
import sys
import os
from unittest.mock import Mock, patch
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from jobs.employee_processing_job import EmployeeProcessingJob
from utils.xml_reader import XMLReader
from utils.transformations import DataTransformations

class TestEmployeeProcessingJob(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for testing"""
        cls.spark = SparkSession.builder \
            .appName("TestEmployeeJob") \
            .master("local[2]") \
            .getOrCreate()
        cls.spark.sparkContext.setLogLevel("WARN")
    
    @classmethod
    def tearDownClass(cls):
        """Clean up Spark session"""
        cls.spark.stop()
    
    def setUp(self):
        """Set up test data"""
        self.test_config = {
            'source_path': 'test_employees.xml',
            'csv_output_path': 'test_output/emp_poc.csv',
            'delta_output_path': 'test_output/delta/employees',
            'commit_interval': 1000
        }
        
        schema = StructType([
            StructField("EMPLOYEE_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True),
            StructField("DEPARTMENT_ID", IntegerType(), True)
        ])
        
        test_data = [
            (1, "John", "Smith", 75000, 10),
            (2, "Jane", "Doe", 82000, 20),
            (3, "Mike", "Johnson", 68000, 10)
        ]
        
        self.test_df = self.spark.createDataFrame(test_data, schema)
    
    def test_xml_reader_validation(self):
        """Test XML reader schema validation"""
        xml_reader = XMLReader(self.spark)
        
        expected_columns = ['EMPLOYEE_ID', 'FIRST_NAME', 'LAST_NAME', 'SALARY', 'DEPARTMENT_ID']
        
        self.assertTrue(xml_reader.validate_xml_schema(self.test_df, expected_columns))
        
        with self.assertRaises(ValueError):
            xml_reader.validate_xml_schema(self.test_df, expected_columns + ['MISSING_COLUMN'])
    
    def test_employee_expression_transformation(self):
        """Test employee expression transformation"""
        transformed_df = DataTransformations.employee_expression_transformation(self.test_df)
        
        self.assertIn("XPK_employee", transformed_df.columns)
        self.assertIn("FK_employees", transformed_df.columns)
        
        self.assertEqual(transformed_df.count(), self.test_df.count())
        
        schema_dict = {field.name: field.dataType for field in transformed_df.schema.fields}
        self.assertEqual(schema_dict["EMPLOYEE_ID"], IntegerType())
        self.assertEqual(schema_dict["SALARY"], IntegerType())
        self.assertEqual(schema_dict["FIRST_NAME"], StringType())
    
    def test_null_value_handling(self):
        """Test null value handling"""
        test_data_with_nulls = [
            (1, None, "Smith", 75000, 10),
            (2, "Jane", None, 82000, 20),
            (3, "Mike", "Johnson", None, 10)
        ]
        
        schema = StructType([
            StructField("EMPLOYEE_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True),
            StructField("DEPARTMENT_ID", IntegerType(), True)
        ])
        
        null_df = self.spark.createDataFrame(test_data_with_nulls, schema)
        cleaned_df = DataTransformations.handle_null_values(null_df)
        
        first_names = [row.FIRST_NAME for row in cleaned_df.collect()]
        last_names = [row.LAST_NAME for row in cleaned_df.collect()]
        
        self.assertIn("*", first_names)
        self.assertIn("*", last_names)
    
    @patch('jobs.employee_processing_job.XMLReader')
    @patch('jobs.employee_processing_job.DataWriters')
    def test_job_execution_flow(self, mock_writers, mock_xml_reader):
        """Test the complete job execution flow"""
        mock_reader_instance = Mock()
        mock_reader_instance.read_employee_xml.return_value = self.test_df
        mock_reader_instance.validate_xml_schema.return_value = True
        mock_xml_reader.return_value = mock_reader_instance
        
        mock_writers.ensure_output_directory.return_value = None
        mock_writers.write_with_commit_interval.return_value = None
        mock_writers.write_to_delta_lake.return_value = None
        
        job = EmployeeProcessingJob(self.test_config)
        job.spark = self.spark  # Use test Spark session
        
        try:
            job.initialize_spark = Mock()
            job.run()
            
            mock_reader_instance.read_employee_xml.assert_called_once()
            mock_reader_instance.validate_xml_schema.assert_called_once()
            mock_writers.write_with_commit_interval.assert_called_once()
            mock_writers.write_to_delta_lake.assert_called_once()
            
        except Exception as e:
            self.fail(f"Job execution failed: {str(e)}")

if __name__ == '__main__':
    unittest.main()
