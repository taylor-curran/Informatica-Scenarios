from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, isnan, isnull, monotonically_increasing_id
from pyspark.sql.types import IntegerType, StringType, LongType
import logging

logger = logging.getLogger(__name__)

class DataTransformations:
    
    @staticmethod
    def convert_informatica_types(df: DataFrame) -> DataFrame:
        """
        Convert Informatica data types to appropriate Spark types
        byte -> IntegerType, short -> IntegerType, string -> StringType
        """
        try:
            transformed_df = df
            
            numeric_fields = ['EMPLOYEE_ID', 'DEPARTMENT_ID', 'DEPT_ID', 'EMP_ID', 'SALARY']
            
            for field in numeric_fields:
                if field in df.columns:
                    transformed_df = transformed_df.withColumn(
                        field, 
                        col(field).cast(IntegerType())
                    )
            
            string_fields = ['FIRST_NAME', 'LAST_NAME', 'DEPT_NAME']
            
            for field in string_fields:
                if field in df.columns:
                    transformed_df = transformed_df.withColumn(
                        field,
                        col(field).cast(StringType())
                    )
            
            logger.info("Successfully converted Informatica data types")
            return transformed_df
            
        except Exception as e:
            logger.error(f"Error in data type conversion: {str(e)}")
            raise
    
    @staticmethod
    def add_generated_keys(df: DataFrame, key_column: str) -> DataFrame:
        """
        Add generated primary keys similar to Informatica's XPK fields
        """
        try:
            df_with_key = df.withColumn(key_column, monotonically_increasing_id().cast(LongType()))
            logger.info(f"Added generated key column: {key_column}")
            return df_with_key
            
        except Exception as e:
            logger.error(f"Error adding generated key {key_column}: {str(e)}")
            raise
    
    @staticmethod
    def employee_expression_transformation(df: DataFrame) -> DataFrame:
        """
        Replicate the EXPTRANS transformation from wf_m_poc_xml_emp.XML
        Simple pass-through expressions for all fields
        """
        try:
            df_with_key = DataTransformations.add_generated_keys(df, "XPK_employee")
            
            df_transformed = df_with_key.withColumn("FK_employees", col("XPK_employee"))
            
            df_final = DataTransformations.convert_informatica_types(df_transformed)
            
            logger.info("Employee expression transformation completed")
            return df_final
            
        except Exception as e:
            logger.error(f"Error in employee expression transformation: {str(e)}")
            raise
    
    @staticmethod
    def department_expression_transformation(df: DataFrame) -> DataFrame:
        """
        Replicate the EXPTRANS_Dept transformation from wf_m_poc_xml_hr.XML
        """
        try:
            df_with_key = DataTransformations.add_generated_keys(df, "XPK_Department")
            
            df_final = DataTransformations.convert_informatica_types(df_with_key)
            
            logger.info("Department expression transformation completed")
            return df_final
            
        except Exception as e:
            logger.error(f"Error in department expression transformation: {str(e)}")
            raise
    
    @staticmethod
    def hr_employee_expression_transformation(df: DataFrame) -> DataFrame:
        """
        Replicate the EXPTRANS_Emp transformation from wf_m_poc_xml_hr.XML
        """
        try:
            df_with_key = DataTransformations.add_generated_keys(df, "XPK_Employee")
            
            df_with_fk = df_with_key.withColumn("FK_Department", col("XPK_Employee"))
            
            df_final = DataTransformations.convert_informatica_types(df_with_fk)
            
            logger.info("HR employee expression transformation completed")
            return df_final
            
        except Exception as e:
            logger.error(f"Error in HR employee expression transformation: {str(e)}")
            raise
    
    @staticmethod
    def handle_null_values(df: DataFrame, null_replacement="*") -> DataFrame:
        """
        Handle null values similar to Informatica's NULL_CHARACTER = "*"
        """
        try:
            string_columns = [field.name for field in df.schema.fields 
                            if field.dataType == StringType()]
            
            df_cleaned = df
            for col_name in string_columns:
                df_cleaned = df_cleaned.withColumn(
                    col_name,
                    when(col(col_name).isNull() | (col(col_name) == ""), null_replacement)
                    .otherwise(col(col_name))
                )
            
            logger.info("Null value handling completed")
            return df_cleaned
            
        except Exception as e:
            logger.error(f"Error in null value handling: {str(e)}")
            raise
