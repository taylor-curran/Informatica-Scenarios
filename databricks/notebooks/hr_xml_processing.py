



from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, monotonically_increasing_id, row_number, broadcast
from pyspark.sql.window import Window
from pyspark.sql.types import *
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)




def read_hr_xml(file_path: str):
    """
    Replace Informatica XML Source Qualifier with Spark XML reader for hierarchical HR data
    
    Original Informatica XML Schema:
    - HR (root)
      - Departments
        - Department (repeating)
          - DEPT_ID (byte)
          - DEPT_NAME (string, length 10000)
          - Employees
            - Employee (repeating)
              - EMP_ID (byte)
              - FIRST_NAME (string, length 10000)
              - LAST_NAME (string, length 10000)
              - SALARY (short)
    """
    try:
        logger.info(f"Reading hierarchical HR XML from: {file_path}")
        
        df_hr = spark.read.format("xml") \
            .option("rootTag", "HR") \
            .option("rowTag", "Departments") \
            .option("treatEmptyValuesAsNulls", "true") \
            .load(file_path)
        
        logger.info("Successfully read HR XML structure")
        return df_hr
        
    except Exception as e:
        logger.error(f"Error reading HR XML: {str(e)}")
        raise


def extract_departments_and_employees(df_hr):
    """
    Extract departments and nested employees from hierarchical XML structure
    Equivalent to Informatica's X_Department and X_Employee groups
    """
    try:
        logger.info("Extracting departments and employees from hierarchical structure")
        
        df_departments_raw = df_hr.select(
            explode(col("Department")).alias("dept")
        ).select(
            col("dept.DEPT_ID").alias("DEPT_ID"),
            col("dept.DEPT_NAME").alias("DEPT_NAME"),
            col("dept.Employees.Employee").alias("employees_array")
        )
        
        dept_window = Window.orderBy(monotonically_increasing_id())
        df_departments = df_departments_raw.select(
            row_number().over(dept_window).alias("XPK_Department"),
            col("DEPT_ID"),
            col("DEPT_NAME"),
            col("employees_array")
        )
        
        df_employees_raw = df_departments.select(
            col("XPK_Department").alias("FK_Department"),  # Foreign key to department
            explode(col("employees_array")).alias("emp")
        ).select(
            col("FK_Department"),
            col("emp.EMP_ID").alias("EMP_ID"),
            col("emp.FIRST_NAME").alias("FIRST_NAME"),
            col("emp.LAST_NAME").alias("LAST_NAME"),
            col("emp.SALARY").alias("SALARY")
        )
        
        emp_window = Window.orderBy(monotonically_increasing_id())
        df_employees = df_employees_raw.select(
            row_number().over(emp_window).alias("XPK_Employee"),
            col("FK_Department"),
            col("EMP_ID"),
            col("FIRST_NAME"),
            col("LAST_NAME"),
            col("SALARY")
        )
        
        df_departments_clean = df_departments.select(
            col("XPK_Department"),
            col("DEPT_ID"),
            col("DEPT_NAME")
        )
        
        logger.info(f"Extracted {df_departments_clean.count()} departments and {df_employees.count()} employees")
        return df_departments_clean, df_employees
        
    except Exception as e:
        logger.error(f"Error extracting departments and employees: {str(e)}")
        raise




def transform_department_data(df_departments):
    """
    Replace Informatica EXPTRANS_Dept with Spark DataFrame operations
    
    Original Informatica Expression fields:
    - XPK_Department (bigint, generated key)
    - DEPT_ID (small integer, precision 5)
    - DEPT_NAME (string, precision 10000)
    """
    try:
        logger.info("Applying department data transformations")
        
        df_dept_transformed = df_departments.select(
            col("XPK_Department").cast(LongType()).alias("XPK_Department"),
            col("DEPT_ID").cast(IntegerType()).alias("DEPT_ID"),
            col("DEPT_NAME").cast(StringType()).alias("DEPT_NAME")
        )
        
        logger.info(f"Department transformation completed. Records: {df_dept_transformed.count()}")
        return df_dept_transformed
        
    except Exception as e:
        logger.error(f"Error in department data transformation: {str(e)}")
        raise

def transform_employee_data(df_employees):
    """
    Replace Informatica EXPTRANS_Emp with Spark DataFrame operations
    
    Original Informatica Expression fields:
    - XPK_Employee (bigint, generated key)
    - FK_Department (bigint, foreign key)
    - EMP_ID (small integer, precision 5)
    - FIRST_NAME (string, precision 10000)
    - LAST_NAME (string, precision 10000)
    - SALARY (small integer, precision 5)
    """
    try:
        logger.info("Applying employee data transformations")
        
        df_emp_transformed = df_employees.select(
            col("XPK_Employee").cast(LongType()).alias("XPK_Employee"),
            col("FK_Department").cast(LongType()).alias("FK_Department"),
            col("EMP_ID").cast(IntegerType()).alias("EMP_ID"),
            col("FIRST_NAME").cast(StringType()).alias("FIRST_NAME"),
            col("LAST_NAME").cast(StringType()).alias("LAST_NAME"),
            col("SALARY").cast(IntegerType()).alias("SALARY")
        )
        
        logger.info(f"Employee transformation completed. Records: {df_emp_transformed.count()}")
        return df_emp_transformed
        
    except Exception as e:
        logger.error(f"Error in employee data transformation: {str(e)}")
        raise




def join_departments_employees(df_departments, df_employees):
    """
    Replace Informatica JNRTRANS (Master Outer Join) with Spark DataFrame join
    
    Original Informatica Joiner settings:
    - Join Type: Master Outer Join
    - Join Condition: FK_Department = XPK_Department
    - Sorted Input: YES
    - Master table: Employees (MASTER ports)
    - Detail table: Departments
    """
    try:
        logger.info("Performing Master Outer Join: FK_Department = XPK_Department")
        
        df_departments_sorted = df_departments.orderBy("XPK_Department")
        df_employees_sorted = df_employees.orderBy("FK_Department")
        
        df_departments_broadcast = broadcast(df_departments_sorted)
        
        df_joined = df_departments_broadcast.join(
            df_employees_sorted,
            df_employees_sorted.FK_Department == df_departments_broadcast.XPK_Department,
            "right_outer"
        ).select(
            col("XPK_Department"),
            col("DEPT_ID"),
            col("DEPT_NAME"),
            col("XPK_Employee"),
            col("FK_Department"),
            col("EMP_ID"),
            col("FIRST_NAME"),
            col("LAST_NAME"),
            col("SALARY")
        )
        
        logger.info(f"Join completed. Joined records: {df_joined.count()}")
        return df_joined
        
    except Exception as e:
        logger.error(f"Error in join operation: {str(e)}")
        raise




def write_hr_csv(df_final, output_path: str):
    """
    Replace Informatica CSV target with Spark CSV writer
    
    Original Informatica CSV settings:
    - Target: hr
    - Delimited: YES
    - Delimiter: ","
    - Codepage: MS1252
    - Field order: XPK_Department, DEPT_ID, DEPT_NAME, XPK_Employee, FK_Department, EMP_ID, FIRST_NAME, LAST_NAME, SALARY
    """
    try:
        logger.info(f"Writing HR CSV to: {output_path}")
        
        df_ordered = df_final.select(
            "XPK_Department",
            "DEPT_ID", 
            "DEPT_NAME",
            "XPK_Employee",
            "FK_Department",
            "EMP_ID",
            "FIRST_NAME",
            "LAST_NAME",
            "SALARY"
        )
        
        df_ordered.write.format("csv") \
            .option("header", "true") \
            .option("delimiter", ",") \
            .option("encoding", "UTF-8") \
            .mode("overwrite") \
            .save(output_path)
            
        logger.info("HR CSV write completed successfully")
        
    except Exception as e:
        logger.error(f"Error writing HR CSV: {str(e)}")
        raise

def write_hr_delta(df_final, delta_table_path: str):
    """
    Implement Delta Lake for ACID compliance and versioning
    """
    try:
        logger.info(f"Writing HR Delta table to: {delta_table_path}")
        
        df_final.write.format("delta") \
            .option("mergeSchema", "true") \
            .mode("overwrite") \
            .partitionBy("DEPT_ID") \
            .save(delta_table_path)
            
        logger.info("HR Delta table write completed successfully")
        
    except Exception as e:
        logger.error(f"Error writing HR Delta table: {str(e)}")
        raise




def process_hr_workflow(input_xml_path: str, output_csv_path: str, output_delta_path: str):
    """
    Main function to execute the complete HR processing workflow
    Replaces Informatica session: s_m_poc_xml_hr
    """
    try:
        logger.info("Starting HR workflow processing")
        
        df_hr = read_hr_xml(input_xml_path)
        df_departments, df_employees = extract_departments_and_employees(df_hr)
        
        df_dept_transformed = transform_department_data(df_departments)
        df_emp_transformed = transform_employee_data(df_employees)
        
        df_dept_transformed.cache()
        df_emp_transformed.cache()
        
        df_joined = join_departments_employees(df_dept_transformed, df_emp_transformed)
        
        write_hr_csv(df_joined, output_csv_path)
        write_hr_delta(df_joined, output_delta_path)
        
        logger.info("Sample output data:")
        df_joined.show(10, truncate=False)
        
        logger.info("HR workflow processing completed successfully")
        return df_joined
        
    except Exception as e:
        logger.error(f"Error in HR workflow processing: {str(e)}")
        raise
    finally:
        if 'df_dept_transformed' in locals():
            df_dept_transformed.unpersist()
        if 'df_emp_transformed' in locals():
            df_emp_transformed.unpersist()




INPUT_XML_PATH = "/FileStore/shared_uploads/HR.xml"
OUTPUT_CSV_PATH = "/FileStore/shared_uploads/output/hr_csv"
OUTPUT_DELTA_PATH = "/FileStore/shared_uploads/output/hr_delta"

if __name__ == "__main__":
    try:
        result_df = process_hr_workflow(INPUT_XML_PATH, OUTPUT_CSV_PATH, OUTPUT_DELTA_PATH)
        print("HR XML processing workflow completed successfully!")
    except Exception as e:
        print(f"Workflow failed: {str(e)}")
        raise




def validate_hr_data(df):
    """
    Data quality validation checks for HR data
    """
    logger.info("Running HR data quality validation")
    
    orphaned_employees = df.filter(col("XPK_Department").isNull()).count()
    if orphaned_employees > 0:
        logger.warning(f"Found {orphaned_employees} employees without matching departments")
    
    null_emp_ids = df.filter(col("EMP_ID").isNull()).count()
    if null_emp_ids > 0:
        logger.warning(f"Found {null_emp_ids} records with null EMP_ID")
    
    invalid_salaries = df.filter((col("SALARY") < 0) | (col("SALARY") > 999999)).count()
    if invalid_salaries > 0:
        logger.warning(f"Found {invalid_salaries} records with invalid salary values")
    
    total_employees = df.filter(col("XPK_Employee").isNotNull()).count()
    employees_with_dept = df.filter(col("FK_Department").isNotNull()).count()
    logger.info(f"Referential integrity: {employees_with_dept}/{total_employees} employees have department references")
    
    logger.info("HR data quality validation completed")
    return df
