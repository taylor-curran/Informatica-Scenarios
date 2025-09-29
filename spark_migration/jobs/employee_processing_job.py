"""
Employee Processing Job - Spark migration of wf_m_poc_xml_emp.XML
Replicates: XML Source Qualifier -> Expression Transformation -> CSV Output
"""

import sys
import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.xml_reader import XMLReader
from utils.transformations import DataTransformations
from utils.writers import DataWriters
from utils.monitoring import WorkflowMonitoring

class EmployeeProcessingJob:
    
    def __init__(self, config: dict):
        self.config = config
        self.monitor = WorkflowMonitoring("s_m_poc_xml_emp")
        self.spark = None
        
    def initialize_spark(self):
        """Initialize Spark session with Delta Lake support"""
        builder = SparkSession.builder \
            .appName("Employee Processing Job") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        
        self.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        self.spark = self.monitor.configure_spark_for_xml(self.spark)
        
        self.monitor.logger.info("Spark session initialized with Delta Lake support")
    
    def run(self):
        """Main execution method replicating wf_m_poc_xml_emp workflow"""
        try:
            self.monitor.start_workflow()
            self.initialize_spark()
            
            xml_reader = XMLReader(self.spark)
            source_path = self.config.get('source_path', 'sample_data/employees.xml')
            
            self.monitor.logger.info(f"Reading XML from: {source_path}")
            raw_df = xml_reader.read_employee_xml(source_path)
            
            expected_columns = ['EMPLOYEE_ID', 'FIRST_NAME', 'LAST_NAME', 'SALARY', 'DEPARTMENT_ID']
            xml_reader.validate_xml_schema(raw_df, expected_columns)
            
            input_count = raw_df.count()
            self.monitor.log_source_stats("employees", input_count)
            
            self.monitor.logger.info("Applying expression transformations")
            transformed_df = DataTransformations.employee_expression_transformation(raw_df)
            
            cleaned_df = DataTransformations.handle_null_values(transformed_df)
            
            output_count = cleaned_df.count()
            self.monitor.log_transformation_stats("EXPTRANS", input_count, output_count)
            
            csv_output_path = self.config.get('csv_output_path', 'output/emp_poc.csv')
            delta_output_path = self.config.get('delta_output_path', 'output/delta/employees')
            
            DataWriters.ensure_output_directory(csv_output_path)
            DataWriters.ensure_output_directory(delta_output_path)
            
            self.monitor.logger.info(f"Writing CSV output to: {csv_output_path}")
            DataWriters.write_with_commit_interval(
                cleaned_df, 
                csv_output_path, 
                commit_interval=self.config.get('commit_interval', 10000)
            )
            
            self.monitor.logger.info(f"Writing Delta Lake output to: {delta_output_path}")
            DataWriters.write_to_delta_lake(cleaned_df, delta_output_path)
            
            self.monitor.log_target_stats("EMP_POC", output_count)
            
            workflow_vars = self.monitor.get_workflow_variables()
            self.monitor.logger.info("Workflow variables:")
            for var_name, var_value in workflow_vars.items():
                self.monitor.logger.info(f"  {var_name}: {var_value}")
            
            self.monitor.end_workflow(success=True)
            self.monitor.logger.info("Employee processing job completed successfully")
            
        except Exception as e:
            self.monitor.log_error(1, str(e))
            self.monitor.end_workflow(success=False)
            raise
        
        finally:
            if self.spark:
                self.spark.stop()

def main():
    """Main entry point for the job"""
    config = {
        'source_path': 'sample_data/employees.xml',
        'csv_output_path': 'output/emp_poc.csv',
        'delta_output_path': 'output/delta/employees',
        'commit_interval': 10000
    }
    
    job = EmployeeProcessingJob(config)
    job.run()

if __name__ == "__main__":
    main()
