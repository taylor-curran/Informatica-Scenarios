from pyspark.sql import SparkSession
import sys
import logging
from bronze_ingestion import BronzeIngestion
from silver_transformation import SilverTransformation

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class HRDataPipeline:
    def __init__(self, config):
        self.config = config
        self.spark = None
        
    def initialize_spark(self):
        logger.info("Initializing Spark session")
        
        self.spark = SparkSession.builder \
            .appName("HR Data Pipeline - Informatica to PySpark") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false") \
            .getOrCreate()
        
        logger.info(f"Spark version: {self.spark.version}")
        return self.spark
    
    def run_bronze_ingestion(self):
        logger.info("=" * 60)
        logger.info("STAGE 1: Bronze Layer Ingestion")
        logger.info("=" * 60)
        
        bronze_ingestion = BronzeIngestion(
            self.spark,
            self.config['input_path'],
            self.config['bronze_base_path']
        )
        
        success = bronze_ingestion.run()
        
        if not success:
            raise Exception("Bronze ingestion failed")
        
        logger.info("Bronze ingestion stage completed successfully")
        return True
    
    def run_silver_transformation(self):
        logger.info("=" * 60)
        logger.info("STAGE 2: Silver Layer Transformation")
        logger.info("=" * 60)
        
        silver_transformation = SilverTransformation(
            self.spark,
            self.config['bronze_base_path'],
            self.config['silver_base_path'],
            self.config.get('csv_output_path')
        )
        
        success = silver_transformation.run()
        
        if not success:
            raise Exception("Silver transformation failed")
        
        logger.info("Silver transformation stage completed successfully")
        return True
    
    def run(self):
        logger.info("=" * 60)
        logger.info("Starting HR Data Pipeline")
        logger.info("=" * 60)
        logger.info(f"Configuration: {self.config}")
        
        try:
            self.initialize_spark()
            
            self.run_bronze_ingestion()
            
            self.run_silver_transformation()
            
            logger.info("=" * 60)
            logger.info("HR Data Pipeline completed successfully!")
            logger.info("=" * 60)
            
            return True
            
        except Exception as e:
            logger.error(f"Pipeline failed with error: {str(e)}")
            raise
        
        finally:
            if self.spark:
                self.spark.stop()
                logger.info("Spark session stopped")


def get_default_config():
    return {
        'input_path': '/dbfs/mnt/raw/hr.xml',
        'bronze_base_path': '/mnt/delta/bronze',
        'silver_base_path': '/mnt/delta/silver',
        'csv_output_path': '/dbfs/mnt/output/hr.csv'
    }


def get_config_from_args():
    if len(sys.argv) > 1:
        return {
            'input_path': sys.argv[1] if len(sys.argv) > 1 else '/dbfs/mnt/raw/hr.xml',
            'bronze_base_path': sys.argv[2] if len(sys.argv) > 2 else '/mnt/delta/bronze',
            'silver_base_path': sys.argv[3] if len(sys.argv) > 3 else '/mnt/delta/silver',
            'csv_output_path': sys.argv[4] if len(sys.argv) > 4 else '/dbfs/mnt/output/hr.csv'
        }
    return get_default_config()


def main():
    config = get_config_from_args()
    
    pipeline = HRDataPipeline(config)
    
    try:
        pipeline.run()
        sys.exit(0)
    except Exception as e:
        logger.error(f"Pipeline execution failed: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    main()
