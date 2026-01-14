"""
JDBC Ingestion Framework - Metrics Collector
Collects and stores metrics about ingestion jobs
"""

from typing import Dict, List, Optional
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from datetime import datetime
import logging


logger = logging.getLogger(__name__)


class MetricsCollector:
    """Collects and manages ingestion metrics"""
    
    def __init__(self, spark: Optional[SparkSession] = None, catalog: str = "jdbc_framework", schema: str = "metadata"):
        self.spark = spark
        self.catalog = catalog
        self.schema = schema
        if spark:
            self.metrics_table = f"{catalog}.{schema}.ingestion_metrics"
            self._initialize_metrics_table()
    
    def _initialize_metrics_table(self):
        """Create metrics tracking table if it doesn't exist"""
        create_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.metrics_table} (
            job_id STRING,
            source_connection STRING,
            source_schema STRING,
            source_table STRING,
            target_catalog STRING,
            target_schema STRING,
            target_table STRING,
            load_type STRING,
            status STRING,
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            duration_seconds DOUBLE,
            rows_extracted BIGINT,
            rows_loaded BIGINT,
            bytes_written BIGINT,
            error_message STRING,
            watermark_value STRING,
            partition_column STRING,
            num_partitions INT,
            created_timestamp TIMESTAMP
        ) USING DELTA
        PARTITIONED BY (DATE(start_time))
        """
        
        try:
            self.spark.sql(create_sql)
            logger.info(f"Metrics table initialized: {self.metrics_table}")
        except Exception as e:
            logger.error(f"Error creating metrics table: {e}")
            raise
    
    def record_job_metrics(self, metrics: Dict):
        """Record metrics for a completed job"""
        if not self.spark:
            logger.warning("Spark session not available, skipping metrics recording")
            return
        
        try:
            from pyspark.sql import Row
            
            # Prepare metrics row
            metrics_row = Row(
                job_id=metrics.get("job_id"),
                source_connection=metrics.get("source_connection", ""),
                source_schema=metrics.get("source_schema", ""),
                source_table=metrics.get("source_table", ""),
                target_catalog=metrics.get("target_catalog", ""),
                target_schema=metrics.get("target_schema", ""),
                target_table=metrics.get("target_table", ""),
                load_type=metrics.get("load_type", ""),
                status=metrics.get("status", "UNKNOWN"),
                start_time=metrics.get("start_time"),
                end_time=metrics.get("end_time"),
                duration_seconds=metrics.get("duration_seconds", 0.0),
                rows_extracted=metrics.get("rows_extracted", 0),
                rows_loaded=metrics.get("rows_loaded", 0),
                bytes_written=metrics.get("bytes_written", 0),
                error_message=metrics.get("error_message"),
                watermark_value=metrics.get("watermark_value"),
                partition_column=metrics.get("partition_column"),
                num_partitions=metrics.get("num_partitions", 0),
                created_timestamp=datetime.now()
            )
            
            # Create DataFrame and append to metrics table
            df = self.spark.createDataFrame([metrics_row])
            df.write.format("delta").mode("append").saveAsTable(self.metrics_table)
            
            logger.info(f"Recorded metrics for job {metrics.get('job_id')}")
            
        except Exception as e:
            logger.error(f"Error recording metrics: {e}")
    
    def get_job_metrics(self, job_id: str) -> Optional[Dict]:
        """Get metrics for a specific job"""
        try:
            query = f"""
            SELECT *
            FROM {self.metrics_table}
            WHERE job_id = '{job_id}'
            """
            
            result = self.spark.sql(query).collect()
            
            if result:
                return result[0].asDict()
            return None
            
        except Exception as e:
            logger.error(f"Error retrieving job metrics: {e}")
            return None
    
    def get_recent_jobs(self, limit: int = 100) -> List[Dict]:
        """Get recent job metrics"""
        try:
            query = f"""
            SELECT *
            FROM {self.metrics_table}
            ORDER BY start_time DESC
            LIMIT {limit}
            """
            
            df = self.spark.sql(query)
            return [row.asDict() for row in df.collect()]
            
        except Exception as e:
            logger.error(f"Error retrieving recent jobs: {e}")
            return []
    
    def get_job_statistics(self, hours: int = 24) -> Dict:
        """Get aggregated statistics for recent jobs"""
        try:
            query = f"""
            SELECT 
                COUNT(*) as total_jobs,
                SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successful_jobs,
                SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_jobs,
                SUM(CASE WHEN status = 'RUNNING' THEN 1 ELSE 0 END) as running_jobs,
                AVG(duration_seconds) as avg_duration_seconds,
                SUM(rows_loaded) as total_rows_loaded,
                SUM(bytes_written) as total_bytes_written,
                MAX(start_time) as last_job_time
            FROM {self.metrics_table}
            WHERE start_time >= current_timestamp() - INTERVAL {hours} HOURS
            """
            
            result = self.spark.sql(query).collect()[0]
            return result.asDict()
            
        except Exception as e:
            logger.error(f"Error retrieving job statistics: {e}")
            return {}
    
    def get_table_metrics(self, source_table: str, days: int = 7) -> List[Dict]:
        """Get metrics for a specific table over time"""
        try:
            query = f"""
            SELECT 
                DATE(start_time) as date,
                COUNT(*) as job_count,
                SUM(rows_loaded) as total_rows,
                AVG(duration_seconds) as avg_duration,
                MAX(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as has_success
            FROM {self.metrics_table}
            WHERE source_table = '{source_table}'
                AND start_time >= current_timestamp() - INTERVAL {days} DAYS
            GROUP BY DATE(start_time)
            ORDER BY date DESC
            """
            
            df = self.spark.sql(query)
            return [row.asDict() for row in df.collect()]
            
        except Exception as e:
            logger.error(f"Error retrieving table metrics: {e}")
            return []
    
    def get_failed_jobs(self, hours: int = 24) -> List[Dict]:
        """Get all failed jobs in the specified time window"""
        try:
            query = f"""
            SELECT 
                job_id,
                source_table,
                target_table,
                start_time,
                duration_seconds,
                error_message
            FROM {self.metrics_table}
            WHERE status = 'FAILED'
                AND start_time >= current_timestamp() - INTERVAL {hours} HOURS
            ORDER BY start_time DESC
            """
            
            df = self.spark.sql(query)
            return [row.asDict() for row in df.collect()]
            
        except Exception as e:
            logger.error(f"Error retrieving failed jobs: {e}")
            return []
    
    def cleanup_old_metrics(self, days: int = 90):
        """Delete metrics older than specified days"""
        try:
            delete_sql = f"""
            DELETE FROM {self.metrics_table}
            WHERE start_time < current_timestamp() - INTERVAL {days} DAYS
            """
            
            self.spark.sql(delete_sql)
            logger.info(f"Cleaned up metrics older than {days} days")
            
        except Exception as e:
            logger.error(f"Error cleaning up old metrics: {e}")
