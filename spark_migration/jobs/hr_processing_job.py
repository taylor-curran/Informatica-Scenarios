"""
HR Processing Job - Spark migration of wf_m_poc_xml_hr.XML
Replicates: XML Source Qualifier -> Expression Transformations -> Joiner -> CSV Output
"""

import sys
import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.xml_reader import XMLReader
from utils.transformations import DataTransformations
from utils.joins import JoinOperations
from utils.writers import DataWriters
from utils.monitoring import WorkflowMonitoring

class HRProcessingJob:
    
    def __init__(self, config: dict):
        self.config = config
        self.monitor = WorkflowMonitoring("s_m_poc_xml_hr")
        self.spark = None
        
    def initialize_spark(self):
        """Initialize Spark session with Delta Lake support"""
        builder = SparkSession.builder \
            .appName("HR Processing Job") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        
        self.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        self.spark = self.monitor.configure_spark_for_xml(self.spark)
        
        self.monitor.logger.info("Spark session initialized with Delta Lake support")
    
    def run(self):
        """Main execution method replicating wf_m_poc_xml_hr workflow"""
        try:
            self.monitor.start_workflow()
            self.initialize_spark()
            
            xml_reader = XMLReader(self.spark)
            source_path = self.config.get('source_path', 'sample_data/hr.xml')
            
            self.monitor.logger.info(f"Reading hierarchical XML from: {source_path}")
            dept_df, emp_df = xml_reader.read_hr_xml(source_path)
            
            xml_reader.validate_xml_schema(dept_df, ['DEPT_ID', 'DEPT_NAME'])
            xml_reader.validate_xml_schema(emp_df, ['EMP_ID', 'FIRST_NAME', 'LAST_NAME', 'SALARY'])
            
            dept_count = dept_df.count()
            emp_count = emp_df.count()
            self.monitor.log_source_stats("HR_Departments", dept_count)
            self.monitor.log_source_stats("HR_Employees", emp_count)
            
            self.monitor.logger.info("Applying department expression transformations")
            transformed_dept_df = DataTransformations.department_expression_transformation(dept_df)
            
            self.monitor.logger.info("Applying employee expression transformations")
            transformed_emp_df = DataTransformations.hr_employee_expression_transformation(emp_df)
            
            cleaned_dept_df = DataTransformations.handle_null_values(transformed_dept_df)
            cleaned_emp_df = DataTransformations.handle_null_values(transformed_emp_df)
            
            self.monitor.log_transformation_stats("EXPTRANS_Dept", dept_count, cleaned_dept_df.count())
            self.monitor.log_transformation_stats("EXPTRANS_Emp", emp_count, cleaned_emp_df.count())
            
            self.monitor.logger.info("Performing Master Outer Join: FK_Department = XPK_Department")
            
            joined_df = JoinOperations.master_outer_join(
                master_df=cleaned_dept_df,
                detail_df=cleaned_emp_df,
                join_condition="FK_Department = XPK_Department",
                broadcast_master=True
            )
            
            join_count = joined_df.count()
            JoinOperations.validate_join_results(joined_df, dept_count)
            self.monitor.log_transformation_stats("JNRTRANS", dept_count + emp_count, join_count)
            
            csv_output_path = self.config.get('csv_output_path', 'output/hr.csv')
            delta_output_path = self.config.get('delta_output_path', 'output/delta/hr')
            
            DataWriters.ensure_output_directory(csv_output_path)
            DataWriters.ensure_output_directory(delta_output_path)
            
            self.monitor.logger.info(f"Writing CSV output to: {csv_output_path}")
            DataWriters.write_with_commit_interval(
                joined_df, 
                csv_output_path, 
                commit_interval=self.config.get('commit_interval', 10000)
            )
            
            self.monitor.logger.info(f"Writing Delta Lake output to: {delta_output_path}")
            DataWriters.write_to_delta_lake(
                joined_df, 
                delta_output_path,
                partition_columns=['DEPT_ID']  # Partition by department for performance
            )
            
            self.monitor.log_target_stats("hr", join_count)
            
            workflow_vars = self.monitor.get_workflow_variables()
            self.monitor.logger.info("Workflow variables:")
            for var_name, var_value in workflow_vars.items():
                self.monitor.logger.info(f"  {var_name}: {var_value}")
            
            self.monitor.end_workflow(success=True)
            self.monitor.logger.info("HR processing job completed successfully")
            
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
        'source_path': 'sample_data/hr.xml',
        'csv_output_path': 'output/hr.csv',
        'delta_output_path': 'output/delta/hr',
        'commit_interval': 10000
    }
    
    job = HRProcessingJob(config)
    job.run()

if __name__ == "__main__":
    main()
