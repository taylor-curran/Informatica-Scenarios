import logging
import time
from datetime import datetime
from pyspark.sql import SparkSession
from typing import Dict, Any

class WorkflowMonitoring:
    
    def __init__(self, workflow_name: str):
        self.workflow_name = workflow_name
        self.start_time = None
        self.end_time = None
        self.status = "INITIALIZED"
        self.error_code = 0
        self.error_message = ""
        self.src_success_rows = 0
        self.src_failed_rows = 0
        self.tgt_success_rows = 0
        self.tgt_failed_rows = 0
        self.total_trans_errors = 0
        
        self.logger = logging.getLogger(f"workflow.{workflow_name}")
        self._setup_logging()
    
    def _setup_logging(self):
        """Set up logging configuration similar to Informatica session logging"""
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        handler.setFormatter(formatter)
        self.logger.addHandler(handler)
        self.logger.setLevel(logging.INFO)
    
    def start_workflow(self):
        """Mark workflow start time and status"""
        self.start_time = datetime.now()
        self.status = "RUNNING"
        self.logger.info(f"Workflow {self.workflow_name} started at {self.start_time}")
    
    def end_workflow(self, success: bool = True):
        """Mark workflow end time and final status"""
        self.end_time = datetime.now()
        self.status = "SUCCESS" if success else "FAILED"
        
        duration = (self.end_time - self.start_time).total_seconds()
        self.logger.info(f"Workflow {self.workflow_name} completed with status {self.status}")
        self.logger.info(f"Total execution time: {duration:.2f} seconds")
    
    def log_transformation_stats(self, transformation_name: str, 
                               input_count: int, output_count: int, error_count: int = 0):
        """Log transformation statistics"""
        self.logger.info(f"Transformation {transformation_name}:")
        self.logger.info(f"  Input rows: {input_count}")
        self.logger.info(f"  Output rows: {output_count}")
        self.logger.info(f"  Error rows: {error_count}")
        
        self.total_trans_errors += error_count
    
    def log_source_stats(self, source_name: str, success_rows: int, failed_rows: int = 0):
        """Log source reading statistics"""
        self.src_success_rows += success_rows
        self.src_failed_rows += failed_rows
        
        self.logger.info(f"Source {source_name}:")
        self.logger.info(f"  Successfully read: {success_rows} rows")
        self.logger.info(f"  Failed to read: {failed_rows} rows")
    
    def log_target_stats(self, target_name: str, success_rows: int, failed_rows: int = 0):
        """Log target writing statistics"""
        self.tgt_success_rows += success_rows
        self.tgt_failed_rows += failed_rows
        
        self.logger.info(f"Target {target_name}:")
        self.logger.info(f"  Successfully loaded: {success_rows} rows")
        self.logger.info(f"  Failed to load: {failed_rows} rows")
    
    def log_error(self, error_code: int, error_message: str):
        """Log error information"""
        self.error_code = error_code
        self.error_message = error_message
        self.logger.error(f"Error {error_code}: {error_message}")
    
    def get_workflow_variables(self) -> Dict[str, Any]:
        """
        Return workflow variables similar to Informatica's workflow variables
        """
        return {
            f"${self.workflow_name}.StartTime": self.start_time,
            f"${self.workflow_name}.EndTime": self.end_time,
            f"${self.workflow_name}.Status": self.status,
            f"${self.workflow_name}.ErrorCode": self.error_code,
            f"${self.workflow_name}.ErrorMsg": self.error_message,
            f"${self.workflow_name}.SrcSuccessRows": self.src_success_rows,
            f"${self.workflow_name}.SrcFailedRows": self.src_failed_rows,
            f"${self.workflow_name}.TgtSuccessRows": self.tgt_success_rows,
            f"${self.workflow_name}.TgtFailedRows": self.tgt_failed_rows,
            f"${self.workflow_name}.TotalTransErrors": self.total_trans_errors
        }
    
    def configure_spark_for_xml(self, spark: SparkSession) -> SparkSession:
        """
        Configure Spark settings optimized for XML processing
        """
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
        
        spark.conf.set("spark.sql.files.maxPartitionBytes", "134217728")  # 128MB
        spark.conf.set("spark.sql.files.openCostInBytes", "4194304")      # 4MB
        
        self.logger.info("Spark configuration optimized for XML processing")
        return spark
