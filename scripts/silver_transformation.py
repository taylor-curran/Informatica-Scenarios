from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit
from pyspark.sql.types import LongType, IntegerType, StringType
from delta import DeltaTable
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SilverTransformation:
    def __init__(self, spark, bronze_base_path, silver_base_path, csv_output_path=None):
        self.spark = spark
        self.bronze_base_path = bronze_base_path
        self.silver_base_path = silver_base_path
        self.csv_output_path = csv_output_path
        
    def read_bronze_table(self, table_name):
        logger.info(f"Reading bronze table: {table_name}")
        
        try:
            bronze_path = f"{self.bronze_base_path}/{table_name}"
            df = self.spark.read.format("delta").load(bronze_path)
            logger.info(f"Successfully read {df.count()} records from {table_name}")
            return df
        except Exception as e:
            logger.error(f"Error reading bronze table {table_name}: {str(e)}")
            raise
    
    def perform_master_outer_join(self, departments_df, employees_df):
        logger.info("Performing Master Outer Join (Employee as master)")
        
        try:
            joined_df = employees_df.join(
                departments_df,
                employees_df.FK_Department == departments_df.XPK_Department,
                "left"
            )
            
            result_df = joined_df.select(
                departments_df.XPK_Department,
                departments_df.DEPT_ID,
                departments_df.DEPT_NAME,
                employees_df.XPK_Employee,
                employees_df.FK_Department,
                employees_df.EMP_ID,
                employees_df.FIRST_NAME,
                employees_df.LAST_NAME,
                employees_df.SALARY
            )
            
            logger.info(f"Join completed. Result has {result_df.count()} records")
            return result_df
            
        except Exception as e:
            logger.error(f"Error performing join: {str(e)}")
            raise
    
    def apply_data_quality_checks(self, df):
        logger.info("Applying data quality checks")
        
        try:
            initial_count = df.count()
            
            validated_df = df.withColumn(
                "EMP_ID",
                col("EMP_ID").cast(IntegerType())
            ).withColumn(
                "DEPT_ID",
                col("DEPT_ID").cast(IntegerType())
            ).withColumn(
                "SALARY",
                col("SALARY").cast(IntegerType())
            )
            
            required_employee_fields = ["XPK_Employee", "EMP_ID", "FIRST_NAME", "LAST_NAME"]
            for field in required_employee_fields:
                null_count = validated_df.filter(col(field).isNull()).count()
                if null_count > 0:
                    logger.warning(f"Found {null_count} null values in required field: {field}")
            
            final_count = validated_df.count()
            logger.info(f"Data quality checks completed. Records: {initial_count} -> {final_count}")
            
            return validated_df
            
        except Exception as e:
            logger.error(f"Error in data quality checks: {str(e)}")
            raise
    
    def write_to_silver(self, df):
        logger.info("Writing to silver layer")
        
        try:
            silver_path = f"{self.silver_base_path}/hr_denormalized"
            
            df.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(silver_path)
            
            logger.info(f"Successfully wrote to {silver_path}")
            
        except Exception as e:
            logger.error(f"Error writing to silver layer: {str(e)}")
            raise
    
    def write_to_csv(self, df):
        if not self.csv_output_path:
            logger.info("CSV output path not specified, skipping CSV write")
            return
        
        logger.info(f"Writing to CSV: {self.csv_output_path}")
        
        try:
            df.coalesce(1).write \
                .format("csv") \
                .mode("overwrite") \
                .option("header", "true") \
                .option("delimiter", ",") \
                .save(self.csv_output_path)
            
            logger.info(f"Successfully wrote CSV to {self.csv_output_path}")
            
        except Exception as e:
            logger.error(f"Error writing to CSV: {str(e)}")
            raise
    
    def generate_summary_statistics(self, df):
        logger.info("Generating summary statistics")
        
        try:
            total_records = df.count()
            total_employees = df.select("XPK_Employee").distinct().count()
            total_departments = df.select("XPK_Department").filter(col("XPK_Department").isNotNull()).distinct().count()
            
            employees_without_dept = df.filter(col("XPK_Department").isNull()).count()
            
            logger.info("=" * 50)
            logger.info("SUMMARY STATISTICS")
            logger.info("=" * 50)
            logger.info(f"Total records in output: {total_records}")
            logger.info(f"Unique employees: {total_employees}")
            logger.info(f"Unique departments: {total_departments}")
            logger.info(f"Employees without department: {employees_without_dept}")
            logger.info("=" * 50)
            
        except Exception as e:
            logger.error(f"Error generating summary statistics: {str(e)}")
    
    def run(self):
        logger.info("Starting silver transformation pipeline")
        
        try:
            departments_df = self.read_bronze_table("departments")
            employees_df = self.read_bronze_table("employees")
            
            joined_df = self.perform_master_outer_join(departments_df, employees_df)
            
            validated_df = self.apply_data_quality_checks(joined_df)
            
            self.write_to_silver(validated_df)
            
            self.write_to_csv(validated_df)
            
            self.generate_summary_statistics(validated_df)
            
            logger.info("Silver transformation pipeline completed successfully")
            return True
            
        except Exception as e:
            logger.error(f"Silver transformation pipeline failed: {str(e)}")
            return False


def main():
    spark = SparkSession.builder \
        .appName("HR Silver Transformation") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    
    bronze_base_path = "/mnt/delta/bronze"
    silver_base_path = "/mnt/delta/silver"
    csv_output_path = "/dbfs/mnt/output/hr.csv"
    
    transformation = SilverTransformation(spark, bronze_base_path, silver_base_path, csv_output_path)
    success = transformation.run()
    
    if success:
        logger.info("Silver transformation completed successfully")
    else:
        logger.error("Silver transformation failed")
        raise Exception("Silver transformation failed")
    
    spark.stop()


if __name__ == "__main__":
    main()
