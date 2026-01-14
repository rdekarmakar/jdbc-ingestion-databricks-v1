"""
JDBC Ingestion Framework - Orchestrator
Manages orchestration of multiple table ingestions with parallelization
"""

from typing import List, Dict, Optional
from pyspark.sql import SparkSession
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import logging

from .config import TableConfig, FrameworkConfig
from .connection_manager import ConnectionManager
from .watermark_manager import WatermarkManager
from .ingestion_engine import IngestionEngine
from .metrics import MetricsCollector


logger = logging.getLogger(__name__)


class IngestionOrchestrator:
    """Orchestrates multiple table ingestions"""
    
    def __init__(
        self,
        spark: SparkSession,
        framework_config: FrameworkConfig
    ):
        self.spark = spark
        self.framework_config = framework_config
        
        # Initialize components
        self.connection_manager = ConnectionManager(spark)
        self.watermark_manager = WatermarkManager(
            spark,
            framework_config.metadata_catalog,
            framework_config.metadata_schema
        )
        self.metrics_collector = MetricsCollector(
            spark,
            framework_config.metadata_catalog,
            framework_config.metadata_schema
        )
        self.ingestion_engine = IngestionEngine(
            spark,
            self.connection_manager,
            self.watermark_manager,
            framework_config
        )
        
        # Initialize configuration storage
        self._initialize_config_storage()
    
    def _initialize_config_storage(self):
        """Create table for storing table configurations"""
        config_table = f"{self.framework_config.metadata_catalog}.{self.framework_config.metadata_schema}.table_configs"
        
        create_sql = f"""
        CREATE TABLE IF NOT EXISTS {config_table} (
            config_id STRING,
            source_connection STRING,
            source_schema STRING,
            source_table STRING,
            target_catalog STRING,
            target_schema STRING,
            target_table STRING,
            load_type STRING,
            partition_column STRING,
            num_partitions INT,
            watermark_column STRING,
            watermark_type STRING,
            enabled BOOLEAN,
            description STRING,
            config_json STRING,
            created_timestamp TIMESTAMP,
            updated_timestamp TIMESTAMP,
            PRIMARY KEY (config_id)
        ) USING DELTA
        """
        
        try:
            self.spark.sql(create_sql)
            logger.info("Table configuration storage initialized")
        except Exception as e:
            logger.error(f"Error creating config storage: {e}")
            raise
    
    def register_table_config(self, config: TableConfig) -> str:
        """Register a table configuration"""
        config_id = f"{config.source_connection}_{config.source_schema}_{config.source_table}"
        config_table = f"{self.framework_config.metadata_catalog}.{self.framework_config.metadata_schema}.table_configs"
        
        import json
        
        merge_sql = f"""
        MERGE INTO {config_table} AS target
        USING (
            SELECT 
                '{config_id}' as config_id,
                '{config.source_connection}' as source_connection,
                '{config.source_schema}' as source_schema,
                '{config.source_table}' as source_table,
                '{config.target_catalog}' as target_catalog,
                '{config.target_schema}' as target_schema,
                '{config.target_table}' as target_table,
                '{config.load_type.value}' as load_type,
                '{config.partition_column or ""}' as partition_column,
                {config.num_partitions} as num_partitions,
                '{config.watermark_column or ""}' as watermark_column,
                '{config.watermark_type}' as watermark_type,
                {str(config.enabled).lower()} as enabled,
                '{config.description or ""}' as description,
                '{json.dumps(config.to_dict())}' as config_json,
                current_timestamp() as created_timestamp,
                current_timestamp() as updated_timestamp
        ) AS source
        ON target.config_id = source.config_id
        WHEN MATCHED THEN
            UPDATE SET *
        WHEN NOT MATCHED THEN
            INSERT *
        """
        
        self.spark.sql(merge_sql)
        logger.info(f"Registered table config: {config_id}")
        return config_id
    
    def get_table_config(self, config_id: str) -> Optional[TableConfig]:
        """Retrieve a table configuration"""
        config_table = f"{self.framework_config.metadata_catalog}.{self.framework_config.metadata_schema}.table_configs"
        
        query = f"""
        SELECT config_json
        FROM {config_table}
        WHERE config_id = '{config_id}'
        """
        
        result = self.spark.sql(query).collect()
        
        if result:
            import json
            config_dict = json.loads(result[0]["config_json"])
            return TableConfig.from_dict(config_dict)
        return None
    
    def get_all_enabled_configs(self) -> List[TableConfig]:
        """Get all enabled table configurations"""
        config_table = f"{self.framework_config.metadata_catalog}.{self.framework_config.metadata_schema}.table_configs"
        
        query = f"""
        SELECT config_json
        FROM {config_table}
        WHERE enabled = true
        ORDER BY source_table
        """
        
        df = self.spark.sql(query)
        
        configs = []
        import json
        for row in df.collect():
            config_dict = json.loads(row["config_json"])
            configs.append(TableConfig.from_dict(config_dict))
        
        return configs
    
    def ingest_table(self, config: TableConfig) -> Dict:
        """Ingest a single table with retry logic"""
        retries = 0
        last_error = None
        
        while retries <= self.framework_config.max_retries:
            try:
                # Execute ingestion
                metrics = self.ingestion_engine.ingest_table(config)
                
                # Add config info to metrics
                metrics.update({
                    "source_connection": config.source_connection,
                    "source_schema": config.source_schema,
                    "load_type": config.load_type.value,
                    "partition_column": config.partition_column,
                    "num_partitions": config.num_partitions,
                    "target_catalog": config.target_catalog,
                    "target_schema": config.target_schema
                })
                
                # Record metrics
                self.metrics_collector.record_job_metrics(metrics)
                
                return metrics
                
            except Exception as e:
                retries += 1
                last_error = str(e)
                
                if retries <= self.framework_config.max_retries:
                    delay = self.framework_config.retry_delay_seconds * (
                        self.framework_config.retry_backoff_multiplier ** (retries - 1)
                    )
                    logger.warning(
                        f"Ingestion failed for {config.get_full_source_name()}, "
                        f"retry {retries}/{self.framework_config.max_retries} after {delay}s: {e}"
                    )
                    import time
                    time.sleep(delay)
                else:
                    logger.error(
                        f"Ingestion failed after {retries} retries for "
                        f"{config.get_full_source_name()}: {e}"
                    )
        
        # Record failure
        failure_metrics = {
            "job_id": f"{config.source_table}_failed_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            "status": "FAILED",
            "error_message": last_error,
            "source_connection": config.source_connection,
            "source_schema": config.source_schema,
            "source_table": config.source_table,
            "target_catalog": config.target_catalog,
            "target_schema": config.target_schema,
            "target_table": config.target_table,
            "start_time": datetime.now(),
            "end_time": datetime.now(),
            "duration_seconds": 0
        }
        self.metrics_collector.record_job_metrics(failure_metrics)
        
        return failure_metrics
    
    def ingest_tables_parallel(
        self,
        configs: List[TableConfig],
        max_workers: int = 4
    ) -> List[Dict]:
        """Ingest multiple tables in parallel"""
        logger.info(f"Starting parallel ingestion of {len(configs)} tables with {max_workers} workers")
        
        results = []
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all jobs
            future_to_config = {
                executor.submit(self.ingest_table, config): config
                for config in configs
            }
            
            # Collect results as they complete
            for future in as_completed(future_to_config):
                config = future_to_config[future]
                try:
                    result = future.result()
                    results.append(result)
                    logger.info(
                        f"Completed {config.get_full_source_name()}: {result['status']}"
                    )
                except Exception as e:
                    logger.error(f"Unexpected error for {config.get_full_source_name()}: {e}")
                    results.append({
                        "status": "FAILED",
                        "error_message": str(e),
                        "source_table": config.get_full_source_name()
                    })
        
        # Summary
        success_count = sum(1 for r in results if r["status"] == "SUCCESS")
        failed_count = sum(1 for r in results if r["status"] == "FAILED")
        
        logger.info(
            f"Parallel ingestion completed: {success_count} succeeded, {failed_count} failed"
        )
        
        return results
    
    def ingest_all_enabled(self, max_workers: int = 4) -> List[Dict]:
        """Ingest all enabled tables"""
        configs = self.get_all_enabled_configs()
        logger.info(f"Found {len(configs)} enabled table configurations")
        
        if not configs:
            logger.warning("No enabled table configurations found")
            return []
        
        return self.ingest_tables_parallel(configs, max_workers)
    
    def get_ingestion_summary(self, hours: int = 24) -> Dict:
        """Get summary of recent ingestions"""
        return self.metrics_collector.get_job_statistics(hours)
    
    def get_failed_jobs(self, hours: int = 24) -> List[Dict]:
        """Get recent failed jobs"""
        return self.metrics_collector.get_failed_jobs(hours)
