from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    monotonically_increasing_id,
    col,
    explode,
    when,
    lit
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType
from delta import DeltaTable
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BronzeIngestion:
    def __init__(self, spark, input_path, bronze_base_path):
        self.spark = spark
        self.input_path = input_path
        self.bronze_base_path = bronze_base_path
        
    def read_xml_hierarchical(self):
        logger.info(f"Reading XML file from: {self.input_path}")
        
        try:
            df = self.spark.read \
                .format("xml") \
                .option("rowTag", "HR") \
                .option("valueTag", "_VALUE") \
                .load(self.input_path)
            
            logger.info("Successfully read XML file")
            return df
        except Exception as e:
            logger.error(f"Error reading XML file: {str(e)}")
            raise
    
    def extract_departments(self, df):
        logger.info("Extracting departments from hierarchical XML")
        
        try:
            departments_df = df.select(
                explode(col("Departments.Department")).alias("dept")
            ).select(
                col("dept.DEPT_ID").cast(IntegerType()).alias("DEPT_ID"),
                col("dept.DEPT_NAME").cast(StringType()).alias("DEPT_NAME")
            )
            
            departments_with_key = departments_df.withColumn(
                "XPK_Department", 
                monotonically_increasing_id() + 1
            )
            
            departments_final = departments_with_key.select(
                "XPK_Department",
                "DEPT_ID",
                "DEPT_NAME"
            )
            
            logger.info(f"Extracted {departments_final.count()} departments")
            return departments_final
            
        except Exception as e:
            logger.error(f"Error extracting departments: {str(e)}")
            raise
    
    def extract_employees(self, df, departments_df):
        logger.info("Extracting employees from hierarchical XML")
        
        try:
            dept_with_emp = df.select(
                explode(col("Departments.Department")).alias("dept")
            ).select(
                col("dept.DEPT_ID").cast(IntegerType()).alias("DEPT_ID"),
                col("dept.Employees.Employee").alias("employees")
            )
            
            dept_lookup = departments_df.select("DEPT_ID", "XPK_Department")
            
            dept_with_fk = dept_with_emp.join(
                dept_lookup,
                "DEPT_ID",
                "left"
            )
            
            employees_exploded = dept_with_fk.select(
                col("XPK_Department").alias("FK_Department"),
                explode(col("employees")).alias("emp")
            )
            
            employees_df = employees_exploded.select(
                col("FK_Department"),
                col("emp.EMP_ID").cast(IntegerType()).alias("EMP_ID"),
                col("emp.FIRST_NAME").cast(StringType()).alias("FIRST_NAME"),
                col("emp.LAST_NAME").cast(StringType()).alias("LAST_NAME"),
                col("emp.SALARY").cast(IntegerType()).alias("SALARY")
            )
            
            employees_df = employees_df.filter(col("EMP_ID").isNotNull())
            
            employees_with_key = employees_df.withColumn(
                "XPK_Employee",
                monotonically_increasing_id() + 1
            )
            
            employees_final = employees_with_key.select(
                "XPK_Employee",
                "FK_Department",
                "EMP_ID",
                "FIRST_NAME",
                "LAST_NAME",
                "SALARY"
            )
            
            logger.info(f"Extracted {employees_final.count()} employees")
            return employees_final
            
        except Exception as e:
            logger.error(f"Error extracting employees: {str(e)}")
            raise
    
    def write_to_bronze(self, df, table_name):
        logger.info(f"Writing to bronze layer: {table_name}")
        
        try:
            output_path = f"{self.bronze_base_path}/{table_name}"
            
            df.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .save(output_path)
            
            logger.info(f"Successfully wrote to {output_path}")
            
        except Exception as e:
            logger.error(f"Error writing to bronze layer: {str(e)}")
            raise
    
    def validate_data_quality(self, df, table_name):
        logger.info(f"Validating data quality for {table_name}")
        
        total_count = df.count()
        null_counts = {}
        
        for column in df.columns:
            null_count = df.filter(col(column).isNull()).count()
            if null_count > 0:
                null_counts[column] = null_count
        
        logger.info(f"Total records in {table_name}: {total_count}")
        if null_counts:
            logger.warning(f"Null values found in {table_name}: {null_counts}")
        else:
            logger.info(f"No null values found in {table_name}")
        
        return total_count > 0
    
    def run(self):
        logger.info("Starting bronze ingestion pipeline")
        
        try:
            raw_df = self.read_xml_hierarchical()
            
            departments_df = self.extract_departments(raw_df)
            self.validate_data_quality(departments_df, "departments")
            self.write_to_bronze(departments_df, "departments")
            
            employees_df = self.extract_employees(raw_df, departments_df)
            self.validate_data_quality(employees_df, "employees")
            self.write_to_bronze(employees_df, "employees")
            
            logger.info("Bronze ingestion pipeline completed successfully")
            return True
            
        except Exception as e:
            logger.error(f"Bronze ingestion pipeline failed: {str(e)}")
            return False


def main():
    spark = SparkSession.builder \
        .appName("HR Bronze Ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    
    input_path = "/dbfs/mnt/raw/hr.xml"
    bronze_base_path = "/mnt/delta/bronze"
    
    ingestion = BronzeIngestion(spark, input_path, bronze_base_path)
    success = ingestion.run()
    
    if success:
        logger.info("Bronze ingestion completed successfully")
    else:
        logger.error("Bronze ingestion failed")
        raise Exception("Bronze ingestion failed")
    
    spark.stop()


if __name__ == "__main__":
    main()
