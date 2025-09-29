from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from delta.tables import DeltaTable
import logging
import os

logger = logging.getLogger(__name__)

class DataWriters:
    
    @staticmethod
    def write_csv_with_headers(df: DataFrame, output_path: str, 
                              delimiter: str = ",", encoding: str = "UTF-8") -> None:
        """
        Write DataFrame to CSV with headers, replicating Informatica's CSV output
        Based on wf_m_poc_xml_emp.XML and wf_m_poc_xml_hr.XML configurations
        """
        try:
            df.coalesce(1) \
              .write \
              .mode("overwrite") \
              .option("header", "true") \
              .option("delimiter", delimiter) \
              .option("encoding", encoding) \
              .option("nullValue", "*") \
              .csv(output_path)
            
            logger.info(f"CSV written successfully to {output_path}")
            
        except Exception as e:
            logger.error(f"Error writing CSV to {output_path}: {str(e)}")
            raise
    
    @staticmethod
    def write_to_delta_lake(df: DataFrame, table_path: str, 
                           partition_columns: list = None, 
                           merge_schema: bool = True) -> None:
        """
        Write DataFrame to Delta Lake for ACID compliance and versioning
        """
        try:
            writer = df.write \
                      .format("delta") \
                      .mode("overwrite")
            
            if merge_schema:
                writer = writer.option("mergeSchema", "true")
            
            if partition_columns:
                writer = writer.partitionBy(*partition_columns)
            
            writer.save(table_path)
            
            logger.info(f"Data written to Delta Lake table at {table_path}")
            
        except Exception as e:
            logger.error(f"Error writing to Delta Lake at {table_path}: {str(e)}")
            raise
    
    @staticmethod
    def create_reject_file(df: DataFrame, reject_path: str, 
                          error_column: str = "error_message") -> None:
        """
        Create reject file for error records, similar to Informatica's .bad files
        """
        try:
            error_df = df.filter(col(error_column).isNotNull())
            
            if error_df.count() > 0:
                error_df.coalesce(1) \
                       .write \
                       .mode("overwrite") \
                       .option("header", "true") \
                       .option("delimiter", ",") \
                       .csv(reject_path)
                
                logger.warning(f"Reject file created at {reject_path} with {error_df.count()} error records")
            else:
                logger.info("No error records found, reject file not created")
                
        except Exception as e:
            logger.error(f"Error creating reject file at {reject_path}: {str(e)}")
            raise
    
    @staticmethod
    def write_with_commit_interval(df: DataFrame, output_path: str, 
                                  commit_interval: int = 10000) -> None:
        """
        Write data with commit intervals similar to Informatica's commit interval of 10,000
        """
        try:
            total_records = df.count()
            num_partitions = max(1, total_records // commit_interval)
            
            df.repartition(num_partitions) \
              .write \
              .mode("overwrite") \
              .option("header", "true") \
              .option("delimiter", ",") \
              .csv(output_path)
            
            logger.info(f"Data written with commit interval strategy: {commit_interval} records per partition")
            
        except Exception as e:
            logger.error(f"Error writing with commit interval: {str(e)}")
            raise
    
    @staticmethod
    def ensure_output_directory(output_path: str) -> None:
        """
        Ensure output directory exists, similar to Informatica's "Create Target Directory"
        """
        try:
            directory = os.path.dirname(output_path)
            if directory and not os.path.exists(directory):
                os.makedirs(directory, exist_ok=True)
                logger.info(f"Created output directory: {directory}")
                
        except Exception as e:
            logger.error(f"Error creating output directory: {str(e)}")
            raise
