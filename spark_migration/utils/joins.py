from pyspark.sql import DataFrame
from pyspark.sql.functions import col, broadcast
import logging

logger = logging.getLogger(__name__)

class JoinOperations:
    
    @staticmethod
    def master_outer_join(master_df: DataFrame, detail_df: DataFrame, 
                         join_condition: str, broadcast_master: bool = True) -> DataFrame:
        """
        Replicate Informatica's Master Outer Join using Spark's left outer join
        Based on wf_m_poc_xml_hr.XML: FK_Department = XPK_Department
        
        Args:
            master_df: The master table (departments)
            detail_df: The detail table (employees) 
            join_condition: Join condition string (e.g., "FK_Department = XPK_Department")
            broadcast_master: Whether to broadcast the master table for performance
        """
        try:
            left_col, right_col = join_condition.replace(" ", "").split("=")
            
            if broadcast_master:
                master_df = broadcast(master_df)
                logger.info("Using broadcast join for master table")
            
            joined_df = master_df.alias("master").join(
                detail_df.alias("detail"),
                col(f"master.{right_col}") == col(f"detail.{left_col}"),
                "left_outer"
            )
            
            master_cols = [col(f"master.{c}").alias(c) for c in master_df.columns]
            detail_cols = [col(f"detail.{c}").alias(c) for c in detail_df.columns 
                          if c not in master_df.columns]
            
            result_df = joined_df.select(*master_cols, *detail_cols)
            
            logger.info(f"Master outer join completed with condition: {join_condition}")
            return result_df
            
        except Exception as e:
            logger.error(f"Error in master outer join: {str(e)}")
            raise
    
    @staticmethod
    def validate_join_results(df: DataFrame, expected_master_count: int) -> bool:
        """
        Validate that join results maintain referential integrity
        """
        try:
            actual_count = df.count()
            
            if actual_count < expected_master_count:
                logger.warning(f"Join result count ({actual_count}) is less than expected master count ({expected_master_count})")
                return False
            
            logger.info(f"Join validation passed: {actual_count} records")
            return True
            
        except Exception as e:
            logger.error(f"Error in join validation: {str(e)}")
            raise
    
    @staticmethod
    def sorted_join(master_df: DataFrame, detail_df: DataFrame, 
                   join_condition: str, sort_columns: list) -> DataFrame:
        """
        Perform sorted join similar to Informatica's "Sorted Input" option
        """
        try:
            sorted_master = master_df.orderBy(*sort_columns)
            sorted_detail = detail_df.orderBy(*sort_columns)
            
            result_df = JoinOperations.master_outer_join(
                sorted_master, sorted_detail, join_condition
            )
            
            logger.info(f"Sorted join completed with sort columns: {sort_columns}")
            return result_df
            
        except Exception as e:
            logger.error(f"Error in sorted join: {str(e)}")
            raise
