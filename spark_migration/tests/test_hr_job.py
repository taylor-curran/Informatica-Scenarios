import unittest
import sys
import os
from unittest.mock import Mock, patch
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from jobs.hr_processing_job import HRProcessingJob
from utils.joins import JoinOperations
from utils.transformations import DataTransformations

class TestHRProcessingJob(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for testing"""
        cls.spark = SparkSession.builder \
            .appName("TestHRJob") \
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
            'source_path': 'test_hr.xml',
            'csv_output_path': 'test_output/hr.csv',
            'delta_output_path': 'test_output/delta/hr',
            'commit_interval': 1000
        }
        
        dept_schema = StructType([
            StructField("DEPT_ID", IntegerType(), True),
            StructField("DEPT_NAME", StringType(), True)
        ])
        
        dept_data = [
            (10, "Engineering"),
            (20, "Marketing"),
            (30, "Sales")
        ]
        
        self.dept_df = self.spark.createDataFrame(dept_data, dept_schema)
        
        emp_schema = StructType([
            StructField("EMP_ID", IntegerType(), True),
            StructField("FIRST_NAME", StringType(), True),
            StructField("LAST_NAME", StringType(), True),
            StructField("SALARY", IntegerType(), True)
        ])
        
        emp_data = [
            (1, "John", "Smith", 75000),
            (2, "Jane", "Doe", 82000),
            (3, "Mike", "Johnson", 68000)
        ]
        
        self.emp_df = self.spark.createDataFrame(emp_data, emp_schema)
    
    def test_department_expression_transformation(self):
        """Test department expression transformation"""
        transformed_df = DataTransformations.department_expression_transformation(self.dept_df)
        
        self.assertIn("XPK_Department", transformed_df.columns)
        
        self.assertEqual(transformed_df.count(), self.dept_df.count())
        
        schema_dict = {field.name: field.dataType for field in transformed_df.schema.fields}
        self.assertEqual(schema_dict["DEPT_ID"], IntegerType())
        self.assertEqual(schema_dict["DEPT_NAME"], StringType())
    
    def test_hr_employee_expression_transformation(self):
        """Test HR employee expression transformation"""
        transformed_df = DataTransformations.hr_employee_expression_transformation(self.emp_df)
        
        self.assertIn("XPK_Employee", transformed_df.columns)
        self.assertIn("FK_Department", transformed_df.columns)
        
        self.assertEqual(transformed_df.count(), self.emp_df.count())
        
        schema_dict = {field.name: field.dataType for field in transformed_df.schema.fields}
        self.assertEqual(schema_dict["EMP_ID"], IntegerType())
        self.assertEqual(schema_dict["SALARY"], IntegerType())
        self.assertEqual(schema_dict["FIRST_NAME"], StringType())
    
    def test_master_outer_join(self):
        """Test master outer join functionality"""
        dept_with_key = DataTransformations.add_generated_keys(self.dept_df, "XPK_Department")
        emp_with_key = DataTransformations.add_generated_keys(self.emp_df, "XPK_Employee")
        
        emp_with_fk = emp_with_key.withColumn("FK_Department", emp_with_key.XPK_Employee % 3 + 1)
        
        joined_df = JoinOperations.master_outer_join(
            master_df=dept_with_key,
            detail_df=emp_with_fk,
            join_condition="FK_Department = XPK_Department"
        )
        
        self.assertGreater(joined_df.count(), 0)
        
        for col_name in dept_with_key.columns:
            self.assertIn(col_name, joined_df.columns)
        
        emp_cols_expected = [col for col in emp_with_fk.columns if col not in dept_with_key.columns]
        for col_name in emp_cols_expected:
            self.assertIn(col_name, joined_df.columns)
    
    def test_join_validation(self):
        """Test join result validation"""
        joined_df = self.dept_df
        
        self.assertTrue(JoinOperations.validate_join_results(joined_df, 3))
        
        self.assertFalse(JoinOperations.validate_join_results(joined_df, 5))
    
    @patch('jobs.hr_processing_job.XMLReader')
    @patch('jobs.hr_processing_job.DataWriters')
    def test_job_execution_flow(self, mock_writers, mock_xml_reader):
        """Test the complete HR job execution flow"""
        mock_reader_instance = Mock()
        mock_reader_instance.read_hr_xml.return_value = (self.dept_df, self.emp_df)
        mock_reader_instance.validate_xml_schema.return_value = True
        mock_xml_reader.return_value = mock_reader_instance
        
        mock_writers.ensure_output_directory.return_value = None
        mock_writers.write_with_commit_interval.return_value = None
        mock_writers.write_to_delta_lake.return_value = None
        
        job = HRProcessingJob(self.test_config)
        job.spark = self.spark  # Use test Spark session
        
        try:
            job.initialize_spark = Mock()
            job.run()
            
            mock_reader_instance.read_hr_xml.assert_called_once()
            self.assertEqual(mock_reader_instance.validate_xml_schema.call_count, 2)  # Called for both dept and emp
            mock_writers.write_with_commit_interval.assert_called_once()
            mock_writers.write_to_delta_lake.assert_called_once()
            
        except Exception as e:
            self.fail(f"HR job execution failed: {str(e)}")

if __name__ == '__main__':
    unittest.main()
