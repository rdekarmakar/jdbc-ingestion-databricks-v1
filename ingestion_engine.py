"""
JDBC Ingestion Framework - Ingestion Engine
Core engine for extracting and loading data from JDBC sources
"""

from typing import Optional, Dict, List
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, current_timestamp, max as spark_max
from datetime import datetime
import logging

from .config import TableConfig, LoadType, FrameworkConfig
from .connection_manager import ConnectionManager
from .watermark_manager import WatermarkManager
from .metrics import MetricsCollector


logger = logging.getLogger(__name__)


class IngestionEngine:
    """Core engine for JDBC data ingestion"""
    
    def __init__(
        self,
        spark: SparkSession,
        connection_manager: ConnectionManager,
        watermark_manager: WatermarkManager,
        framework_config: FrameworkConfig
    ):
        self.spark = spark
        self.connection_manager = connection_manager
        self.watermark_manager = watermark_manager
        self.framework_config = framework_config
        self.metrics = MetricsCollector()
        
    def ingest_table(self, config: TableConfig) -> Dict:
        """
        Main entry point for table ingestion
        Returns metrics about the ingestion job
        """
        job_id = f"{config.source_table}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        logger.info(f"Starting ingestion job {job_id} for {config.get_full_source_name()}")
        start_time = datetime.now()
        
        try:
            # Validate configuration
            self._validate_config(config)
            
            # Extract data based on load type
            if config.load_type == LoadType.FULL:
                df = self._extract_full(config)
            elif config.load_type == LoadType.INCREMENTAL:
                df = self._extract_incremental(config)
            elif config.load_type == LoadType.CDC:
                df = self._extract_cdc(config)
            else:
                raise ValueError(f"Unsupported load type: {config.load_type}")
            
            # Add metadata columns
            df = self._add_metadata_columns(df, job_id)
            
            # Load to target
            metrics = self._load_to_target(df, config, job_id)
            
            # Update watermark if incremental
            if config.load_type == LoadType.INCREMENTAL and config.watermark_column:
                self._update_watermark(df, config)
            
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            metrics.update({
                "job_id": job_id,
                "status": "SUCCESS",
                "start_time": start_time,
                "end_time": end_time,
                "duration_seconds": duration,
                "source_table": config.get_full_source_name(),
                "target_table": config.get_full_target_name()
            })
            
            logger.info(f"Job {job_id} completed successfully in {duration:.2f}s")
            return metrics
            
        except Exception as e:
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            logger.error(f"Job {job_id} failed: {str(e)}", exc_info=True)
            
            return {
                "job_id": job_id,
                "status": "FAILED",
                "error_message": str(e),
                "start_time": start_time,
                "end_time": end_time,
                "duration_seconds": duration,
                "source_table": config.get_full_source_name(),
                "target_table": config.get_full_target_name()
            }
    
    def _validate_config(self, config: TableConfig):
        """Validate table configuration"""
        if config.load_type == LoadType.INCREMENTAL and not config.watermark_column:
            raise ValueError("Incremental load requires watermark_column")
        
        if config.load_type == LoadType.CDC and not config.cdc_key_columns:
            raise ValueError("CDC load requires cdc_key_columns")
    
    def _extract_full(self, config: TableConfig) -> DataFrame:
        """Extract full table"""
        logger.info(f"Performing full extraction for {config.get_full_source_name()}")
        
        conn_config = self.connection_manager.get_connection(config.source_connection)
        jdbc_options = self.connection_manager.get_jdbc_options(conn_config)
        
        # Build the query
        if config.custom_query:
            table_or_query = f"({config.custom_query}) as custom_query"
        else:
            table_or_query = config.get_full_source_name()
            if config.where_clause:
                table_or_query = f"(SELECT * FROM {table_or_query} WHERE {config.where_clause}) as filtered_query"
        
        # Read options
        read_options = {
            **jdbc_options,
            "fetchsize": str(config.fetch_size)
        }
        
        # Configure partitioning if specified
        if config.partition_column:
            if config.lower_bound is None or config.upper_bound is None:
                # Auto-detect bounds
                lower, upper = self.connection_manager.get_partition_bounds(
                    config.source_connection,
                    config.source_schema,
                    config.source_table,
                    config.partition_column
                )
            else:
                lower = config.lower_bound
                upper = config.upper_bound
            
            df = self.spark.read.jdbc(
                url=jdbc_options["url"],
                table=table_or_query,
                column=config.partition_column,
                lowerBound=lower,
                upperBound=upper,
                numPartitions=config.num_partitions,
                properties=read_options
            )
        else:
            df = self.spark.read.jdbc(
                url=jdbc_options["url"],
                table=table_or_query,
                properties=read_options
            )
        
        return df
    
    def _extract_incremental(self, config: TableConfig) -> DataFrame:
        """Extract incremental data based on watermark"""
        logger.info(f"Performing incremental extraction for {config.get_full_source_name()}")
        
        # Get last watermark
        last_watermark = self.watermark_manager.get_watermark(
            config.source_connection,
            config.source_schema,
            config.source_table,
            config.watermark_column
        )
        
        # Build incremental query
        base_table = config.get_full_source_name()
        
        if last_watermark:
            if config.watermark_type == "timestamp":
                where_clause = f"{config.watermark_column} > '{last_watermark}'"
            else:
                where_clause = f"{config.watermark_column} > {last_watermark}"
            
            logger.info(f"Extracting data with watermark filter: {where_clause}")
        else:
            where_clause = "1=1"
            logger.info("No previous watermark found, extracting all data")
        
        # Combine with additional where clause if exists
        if config.where_clause:
            where_clause = f"({where_clause}) AND ({config.where_clause})"
        
        incremental_config = TableConfig(
            source_connection=config.source_connection,
            source_schema=config.source_schema,
            source_table=config.source_table,
            target_catalog=config.target_catalog,
            target_schema=config.target_schema,
            target_table=config.target_table,
            partition_column=config.partition_column,
            num_partitions=config.num_partitions,
            fetch_size=config.fetch_size,
            where_clause=where_clause
        )
        
        return self._extract_full(incremental_config)
    
    def _extract_cdc(self, config: TableConfig) -> DataFrame:
        """Extract CDC data"""
        logger.info(f"Performing CDC extraction for {config.get_full_source_name()}")
        
        # This is a placeholder - actual CDC implementation depends on source system
        # Options include:
        # 1. Trigger-based CDC tables
        # 2. Log-based CDC (Debezium, Oracle LogMiner, SQL Server CT)
        # 3. Timestamp-based change tracking
        
        # For now, implement as incremental with delete flag
        df = self._extract_incremental(config)
        
        # If delete column exists, mark deletes
        if config.cdc_delete_column:
            df = df.withColumn(
                "_is_deleted",
                col(config.cdc_delete_column).cast("boolean")
            )
        
        return df
    
    def _add_metadata_columns(self, df: DataFrame, job_id: str) -> DataFrame:
        """Add framework metadata columns"""
        return df \
            .withColumn("_ingestion_timestamp", current_timestamp()) \
            .withColumn("_ingestion_job_id", lit(job_id))
    
    def _load_to_target(self, df: DataFrame, config: TableConfig, job_id: str) -> Dict:
        """Load data to target Delta table"""
        target_table = config.get_full_target_name()
        
        logger.info(f"Loading data to {target_table}")
        
        # Count rows before write
        row_count = df.count()
        
        if row_count == 0:
            logger.info("No new data to load")
            return {
                "rows_extracted": 0,
                "rows_loaded": 0,
                "bytes_written": 0
            }
        
        logger.info(f"Writing {row_count} rows to {target_table}")
        
        # Write options
        write_options = {
            "mergeSchema": str(config.enable_schema_evolution).lower(),
            "overwriteSchema": "false"
        }
        
        try:
            if config.load_type == LoadType.FULL:
                # Overwrite mode for full loads
                df.write \
                    .format("delta") \
                    .mode("overwrite") \
                    .options(**write_options) \
                    .saveAsTable(target_table)
                rows_loaded = row_count
                
            elif config.load_type == LoadType.INCREMENTAL:
                # Append mode for incremental
                df.write \
                    .format("delta") \
                    .mode("append") \
                    .options(**write_options) \
                    .saveAsTable(target_table)
                rows_loaded = row_count
                
            elif config.load_type == LoadType.CDC:
                # Merge for CDC
                rows_loaded = self._merge_cdc_data(df, config, target_table)
            
            else:
                raise ValueError(f"Unsupported load type: {config.load_type}")
            
            # Get table stats
            table_df = self.spark.sql(f"DESCRIBE DETAIL {target_table}")
            table_info = table_df.collect()[0]
            
            return {
                "rows_extracted": row_count,
                "rows_loaded": rows_loaded,
                "bytes_written": table_info.get("sizeInBytes", 0)
            }
            
        except Exception as e:
            logger.error(f"Error loading to {target_table}: {e}")
            raise
    
    def _merge_cdc_data(self, df: DataFrame, config: TableConfig, target_table: str) -> int:
        """Merge CDC data using Delta merge"""
        from delta.tables import DeltaTable
        
        # Create temp view
        temp_view = f"temp_cdc_{config.source_table}"
        df.createOrReplaceTempView(temp_view)
        
        # Build merge condition
        key_conditions = " AND ".join([
            f"target.{col} = source.{col}" for col in config.cdc_key_columns
        ])
        
        # Get or create Delta table
        if self.spark.catalog.tableExists(target_table):
            delta_table = DeltaTable.forName(self.spark, target_table)
        else:
            # Create table on first run
            df.write.format("delta").saveAsTable(target_table)
            return df.count()
        
        # Perform merge
        merge_builder = delta_table.alias("target").merge(
            df.alias("source"),
            key_conditions
        )
        
        # Handle deletes if delete column exists
        if config.cdc_delete_column and "_is_deleted" in df.columns:
            merge_builder = merge_builder.whenMatchedDelete(
                condition="source._is_deleted = true"
            )
        
        # Update matched records
        merge_builder = merge_builder.whenMatchedUpdateAll()
        
        # Insert new records
        merge_builder = merge_builder.whenNotMatchedInsertAll()
        
        # Execute merge
        merge_result = merge_builder.execute()
        
        # Return number of rows affected
        return df.count()
    
    def _update_watermark(self, df: DataFrame, config: TableConfig):
        """Update watermark after successful load"""
        try:
            # Get max value of watermark column
            max_watermark = df.agg(
                spark_max(col(config.watermark_column)).alias("max_val")
            ).collect()[0]["max_val"]
            
            if max_watermark:
                self.watermark_manager.update_watermark(
                    config.source_connection,
                    config.source_schema,
                    config.source_table,
                    config.watermark_column,
                    str(max_watermark)
                )
                logger.info(f"Updated watermark to {max_watermark}")
                
        except Exception as e:
            logger.warning(f"Failed to update watermark: {e}")
