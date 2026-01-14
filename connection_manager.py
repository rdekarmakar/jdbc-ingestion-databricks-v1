"""
JDBC Ingestion Framework - Connection Manager
Handles JDBC connections, credential management, and connection pooling
"""

from typing import Dict, Optional
from pyspark.sql import SparkSession
import logging
from .config import JDBCConnectionConfig, DatabaseType


logger = logging.getLogger(__name__)


class ConnectionManager:
    """Manages JDBC connections and credentials"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.connections: Dict[str, JDBCConnectionConfig] = {}
        
    def register_connection(self, config: JDBCConnectionConfig):
        """Register a new JDBC connection"""
        self.connections[config.connection_name] = config
        logger.info(f"Registered connection: {config.connection_name}")
    
    def get_connection(self, connection_name: str) -> JDBCConnectionConfig:
        """Get connection configuration by name"""
        if connection_name not in self.connections:
            raise ValueError(f"Connection not found: {connection_name}")
        return self.connections[connection_name]
    
    def get_credentials(self, config: JDBCConnectionConfig) -> tuple[str, str]:
        """Retrieve credentials from Databricks Secrets"""
        try:
            username = self.spark.conf.get(
                f"spark.{config.username_secret_scope}.{config.username_secret_key}",
                None
            )
            password = self.spark.conf.get(
                f"spark.{config.password_secret_scope}.{config.password_secret_key}",
                None
            )
            
            if not username or not password:
                # Try dbutils (if available in Databricks environment)
                try:
                    from pyspark.dbutils import DBUtils
                    dbutils = DBUtils(self.spark)
                    username = dbutils.secrets.get(
                        scope=config.username_secret_scope,
                        key=config.username_secret_key
                    )
                    password = dbutils.secrets.get(
                        scope=config.password_secret_scope,
                        key=config.password_secret_key
                    )
                except ImportError:
                    raise ValueError("Unable to retrieve credentials. Ensure secrets are configured.")
            
            return username, password
            
        except Exception as e:
            logger.error(f"Error retrieving credentials for {config.connection_name}: {e}")
            raise
    
    def get_jdbc_options(self, config: JDBCConnectionConfig) -> Dict[str, str]:
        """Build JDBC connection options"""
        username, password = self.get_credentials(config)
        
        options = {
            "url": config.get_jdbc_url(),
            "driver": config.get_driver_class(),
            "user": username,
            "password": password,
        }
        
        # Add default connection pool settings
        default_options = {
            "connectionTimeout": "30000",
            "socketTimeout": "60000",
            "tcpKeepAlive": "true",
        }
        
        # Database-specific optimizations
        if config.database_type == DatabaseType.MYSQL:
            default_options.update({
                "zeroDateTimeBehavior": "convertToNull",
                "tinyInt1isBit": "false",
                "useSSL": "false",
                "allowPublicKeyRetrieval": "true"
            })
        elif config.database_type == DatabaseType.POSTGRESQL:
            default_options.update({
                "prepareThreshold": "0",
                "reWriteBatchedInserts": "true"
            })
        elif config.database_type == DatabaseType.ORACLE:
            default_options.update({
                "oracle.jdbc.timezoneAsRegion": "false"
            })
        
        # Merge with custom options (custom options take precedence)
        options.update(default_options)
        if config.jdbc_options:
            options.update(config.jdbc_options)
        
        return options
    
    def test_connection(self, connection_name: str) -> bool:
        """Test if a connection is working"""
        try:
            config = self.get_connection(connection_name)
            options = self.get_jdbc_options(config)
            
            # Try a simple query
            test_query = "(SELECT 1 as test) as test_query"
            df = self.spark.read.jdbc(
                url=options["url"],
                table=test_query,
                properties=options
            )
            
            result = df.collect()
            logger.info(f"Connection test successful: {connection_name}")
            return True
            
        except Exception as e:
            logger.error(f"Connection test failed for {connection_name}: {e}")
            return False
    
    def get_table_metadata(self, connection_name: str, schema: str, table: str) -> Dict:
        """Get metadata about a table (column names, types, row count estimate)"""
        try:
            config = self.get_connection(connection_name)
            options = self.get_jdbc_options(config)
            
            full_table = f"{schema}.{table}" if schema else table
            
            # Get schema information
            df = self.spark.read.jdbc(
                url=options["url"],
                table=f"(SELECT * FROM {full_table} WHERE 1=0) as schema_query",
                properties=options
            )
            
            columns = df.schema.fields
            
            metadata = {
                "table_name": table,
                "schema_name": schema,
                "columns": [
                    {
                        "name": col.name,
                        "type": str(col.dataType),
                        "nullable": col.nullable
                    }
                    for col in columns
                ],
                "column_count": len(columns)
            }
            
            logger.info(f"Retrieved metadata for {full_table}: {len(columns)} columns")
            return metadata
            
        except Exception as e:
            logger.error(f"Error getting metadata for {schema}.{table}: {e}")
            raise
    
    def get_partition_bounds(
        self,
        connection_name: str,
        schema: str,
        table: str,
        partition_column: str
    ) -> tuple[int, int]:
        """Get min and max values for a partition column"""
        try:
            config = self.get_connection(connection_name)
            options = self.get_jdbc_options(config)
            
            full_table = f"{schema}.{table}" if schema else table
            query = f"""
                (SELECT 
                    MIN({partition_column}) as min_val,
                    MAX({partition_column}) as max_val
                FROM {full_table}) as bounds_query
            """
            
            df = self.spark.read.jdbc(
                url=options["url"],
                table=query,
                properties=options
            )
            
            result = df.collect()[0]
            min_val = result["min_val"]
            max_val = result["max_val"]
            
            logger.info(f"Partition bounds for {full_table}.{partition_column}: {min_val} to {max_val}")
            return min_val, max_val
            
        except Exception as e:
            logger.error(f"Error getting partition bounds: {e}")
            raise
