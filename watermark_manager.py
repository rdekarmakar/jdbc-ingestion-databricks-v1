"""
JDBC Ingestion Framework - Watermark Manager
Manages watermarks for incremental data loading
"""

from typing import Optional, Dict
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp
from datetime import datetime
import logging


logger = logging.getLogger(__name__)


class WatermarkManager:
    """Manages high watermarks for incremental loading"""
    
    def __init__(self, spark: SparkSession, catalog: str, schema: str):
        self.spark = spark
        self.catalog = catalog
        self.schema = schema
        self.watermark_table = f"{catalog}.{schema}.watermarks"
        self._initialize_watermark_table()
    
    def _initialize_watermark_table(self):
        """Create watermark tracking table if it doesn't exist"""
        create_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.watermark_table} (
            source_connection STRING,
            source_schema STRING,
            source_table STRING,
            watermark_column STRING,
            watermark_value STRING,
            watermark_type STRING,
            last_updated_timestamp TIMESTAMP,
            PRIMARY KEY (source_connection, source_schema, source_table, watermark_column)
        ) USING DELTA
        """
        
        try:
            self.spark.sql(create_sql)
            logger.info(f"Watermark table initialized: {self.watermark_table}")
        except Exception as e:
            logger.error(f"Error creating watermark table: {e}")
            raise
    
    def get_watermark(
        self,
        source_connection: str,
        source_schema: str,
        source_table: str,
        watermark_column: str
    ) -> Optional[str]:
        """Get the last watermark value for a table"""
        try:
            query = f"""
            SELECT watermark_value
            FROM {self.watermark_table}
            WHERE source_connection = '{source_connection}'
                AND source_schema = '{source_schema}'
                AND source_table = '{source_table}'
                AND watermark_column = '{watermark_column}'
            """
            
            result = self.spark.sql(query).collect()
            
            if result:
                watermark_value = result[0]["watermark_value"]
                logger.info(
                    f"Retrieved watermark for {source_table}.{watermark_column}: {watermark_value}"
                )
                return watermark_value
            else:
                logger.info(f"No watermark found for {source_table}.{watermark_column}")
                return None
                
        except Exception as e:
            logger.warning(f"Error retrieving watermark: {e}")
            return None
    
    def update_watermark(
        self,
        source_connection: str,
        source_schema: str,
        source_table: str,
        watermark_column: str,
        watermark_value: str,
        watermark_type: str = "timestamp"
    ):
        """Update or insert watermark value"""
        try:
            # Use MERGE for upsert
            merge_sql = f"""
            MERGE INTO {self.watermark_table} AS target
            USING (
                SELECT 
                    '{source_connection}' as source_connection,
                    '{source_schema}' as source_schema,
                    '{source_table}' as source_table,
                    '{watermark_column}' as watermark_column,
                    '{watermark_value}' as watermark_value,
                    '{watermark_type}' as watermark_type,
                    current_timestamp() as last_updated_timestamp
            ) AS source
            ON target.source_connection = source.source_connection
                AND target.source_schema = source.source_schema
                AND target.source_table = source.source_table
                AND target.watermark_column = source.watermark_column
            WHEN MATCHED THEN
                UPDATE SET
                    watermark_value = source.watermark_value,
                    watermark_type = source.watermark_type,
                    last_updated_timestamp = source.last_updated_timestamp
            WHEN NOT MATCHED THEN
                INSERT *
            """
            
            self.spark.sql(merge_sql)
            logger.info(
                f"Updated watermark for {source_table}.{watermark_column} to {watermark_value}"
            )
            
        except Exception as e:
            logger.error(f"Error updating watermark: {e}")
            raise
    
    def reset_watermark(
        self,
        source_connection: str,
        source_schema: str,
        source_table: str,
        watermark_column: Optional[str] = None
    ):
        """Reset watermark (delete record)"""
        try:
            if watermark_column:
                delete_sql = f"""
                DELETE FROM {self.watermark_table}
                WHERE source_connection = '{source_connection}'
                    AND source_schema = '{source_schema}'
                    AND source_table = '{source_table}'
                    AND watermark_column = '{watermark_column}'
                """
            else:
                # Reset all watermarks for the table
                delete_sql = f"""
                DELETE FROM {self.watermark_table}
                WHERE source_connection = '{source_connection}'
                    AND source_schema = '{source_schema}'
                    AND source_table = '{source_table}'
                """
            
            self.spark.sql(delete_sql)
            logger.info(f"Reset watermark for {source_table}")
            
        except Exception as e:
            logger.error(f"Error resetting watermark: {e}")
            raise
    
    def get_all_watermarks(self, source_connection: Optional[str] = None) -> list:
        """Get all watermarks, optionally filtered by connection"""
        try:
            if source_connection:
                query = f"""
                SELECT *
                FROM {self.watermark_table}
                WHERE source_connection = '{source_connection}'
                ORDER BY last_updated_timestamp DESC
                """
            else:
                query = f"""
                SELECT *
                FROM {self.watermark_table}
                ORDER BY last_updated_timestamp DESC
                """
            
            df = self.spark.sql(query)
            return df.collect()
            
        except Exception as e:
            logger.error(f"Error retrieving watermarks: {e}")
            return []
