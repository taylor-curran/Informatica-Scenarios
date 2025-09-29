



from pyspark.sql import SparkSession
from pyspark.sql.functions import col, monotonically_increasing_id, row_number
from pyspark.sql.window import Window
from pyspark.sql.types import *
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)




def read_employee_xml(file_path: str):
    """
    Replace Informatica XML Source Qualifier with Spark XML reader
    
    Original Informatica XML Schema:
    - employees (root)
      - employee (repeating)
        - EMPLOYEE_ID (byte)
        - FIRST_NAME (string, length 10000)
        - LAST_NAME (string, length 10000) 
        - SALARY (short)
        - DEPARTMENT_ID (byte)
    """
    try:
        logger.info(f"Reading employee XML from: {file_path}")
        
        df_employees = spark.read.format("xml") \
            .option("rootTag", "employees") \
            .option("rowTag", "employee") \
            .option("treatEmptyValuesAsNulls", "true") \
            .load(file_path)
        
        logger.info(f"Successfully read {df_employees.count()} employee records")
        return df_employees
        
    except Exception as e:
        logger.error(f"Error reading employee XML: {str(e)}")
        raise




def transform_employee_data(df_employees):
    """
    Replace Informatica Expression transformation with Spark DataFrame operations
    
    Original Informatica Expression fields:
    - XPK_employee (bigint, generated key)
    - FK_employees (bigint, foreign key)
    - EMPLOYEE_ID (small integer, precision 5)
    - FIRST_NAME (string, precision 10000)
    - LAST_NAME (string, precision 10000)
    - SALARY (small integer, precision 5)
    - DEPARTMENT_ID (small integer, precision 5)
    """
    try:
        logger.info("Applying employee data transformations")
        
        window_spec = Window.orderBy(monotonically_increasing_id())
        
        df_transformed = df_employees.select(
            row_number().over(window_spec).alias("XPK_employee"),
            
            row_number().over(window_spec).alias("FK_employees"),
            
            col("EMPLOYEE_ID").cast(IntegerType()).alias("EMPLOYEE_ID"),
            col("FIRST_NAME").cast(StringType()).alias("FIRST_NAME"),
            col("LAST_NAME").cast(StringType()).alias("LAST_NAME"),
            col("SALARY").cast(IntegerType()).alias("SALARY"),
            col("DEPARTMENT_ID").cast(IntegerType()).alias("DEPARTMENT_ID")
        )
        
        df_validated = df_transformed.filter(
            col("EMPLOYEE_ID").isNotNull()  # Primary key constraint
        )
        
        logger.info(f"Transformation completed. Records after validation: {df_validated.count()}")
        return df_validated
        
    except Exception as e:
        logger.error(f"Error in employee data transformation: {str(e)}")
        raise




def write_employee_csv(df_final, output_path: str):
    """
    Replace Informatica CSV target with Spark CSV writer
    
    Original Informatica CSV settings:
    - Delimited: YES
    - Delimiter: ","
    - Codepage: MS1252
    - Headers: Implied from field names
    """
    try:
        logger.info(f"Writing employee CSV to: {output_path}")
        
        df_final.write.format("csv") \
            .option("header", "true") \
            .option("delimiter", ",") \
            .option("encoding", "UTF-8") \
            .mode("overwrite") \
            .save(output_path)
            
        logger.info("Employee CSV write completed successfully")
        
    except Exception as e:
        logger.error(f"Error writing employee CSV: {str(e)}")
        raise

def write_employee_delta(df_final, delta_table_path: str):
    """
    Implement Delta Lake for ACID compliance and versioning
    """
    try:
        logger.info(f"Writing employee Delta table to: {delta_table_path}")
        
        df_final.write.format("delta") \
            .option("mergeSchema", "true") \
            .mode("overwrite") \
            .save(delta_table_path)
            
        logger.info("Employee Delta table write completed successfully")
        
    except Exception as e:
        logger.error(f"Error writing employee Delta table: {str(e)}")
        raise




def process_employee_workflow(input_xml_path: str, output_csv_path: str, output_delta_path: str):
    """
    Main function to execute the complete employee processing workflow
    Replaces Informatica session: s_m_poc_xml_emp
    """
    try:
        logger.info("Starting employee workflow processing")
        
        df_employees = read_employee_xml(input_xml_path)
        
        df_transformed = transform_employee_data(df_employees)
        
        df_transformed.cache()
        
        write_employee_csv(df_transformed, output_csv_path)
        write_employee_delta(df_transformed, output_delta_path)
        
        logger.info("Sample output data:")
        df_transformed.show(10, truncate=False)
        
        logger.info("Employee workflow processing completed successfully")
        return df_transformed
        
    except Exception as e:
        logger.error(f"Error in employee workflow processing: {str(e)}")
        raise
    finally:
        if 'df_transformed' in locals():
            df_transformed.unpersist()




INPUT_XML_PATH = "/FileStore/shared_uploads/employees.xml"
OUTPUT_CSV_PATH = "/FileStore/shared_uploads/output/employee_csv"
OUTPUT_DELTA_PATH = "/FileStore/shared_uploads/output/employee_delta"

if __name__ == "__main__":
    try:
        result_df = process_employee_workflow(INPUT_XML_PATH, OUTPUT_CSV_PATH, OUTPUT_DELTA_PATH)
        print("Employee XML processing workflow completed successfully!")
    except Exception as e:
        print(f"Workflow failed: {str(e)}")
        raise




def validate_employee_data(df):
    """
    Data quality validation checks
    """
    logger.info("Running data quality validation")
    
    null_employee_ids = df.filter(col("EMPLOYEE_ID").isNull()).count()
    if null_employee_ids > 0:
        logger.warning(f"Found {null_employee_ids} records with null EMPLOYEE_ID")
    
    invalid_salaries = df.filter((col("SALARY") < 0) | (col("SALARY") > 999999)).count()
    if invalid_salaries > 0:
        logger.warning(f"Found {invalid_salaries} records with invalid salary values")
    
    long_names = df.filter(
        (col("FIRST_NAME").isNotNull() & (length(col("FIRST_NAME")) > 10000)) |
        (col("LAST_NAME").isNotNull() & (length(col("LAST_NAME")) > 10000))
    ).count()
    if long_names > 0:
        logger.warning(f"Found {long_names} records with names exceeding length limits")
    
    logger.info("Data quality validation completed")
    return df
