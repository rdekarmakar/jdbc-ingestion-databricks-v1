"""
JDBC Ingestion Framework - Configuration Module
Manages database connections, secrets, and framework settings
"""

from dataclasses import dataclass, field
from typing import Dict, Optional, List
from enum import Enum
import json


class LoadType(Enum):
    """Supported load types"""
    FULL = "full"
    INCREMENTAL = "incremental"
    CDC = "cdc"
    MERGE = "merge"


class DatabaseType(Enum):
    """Supported database types"""
    MYSQL = "mysql"
    POSTGRESQL = "postgresql"
    ORACLE = "oracle"
    SQLSERVER = "sqlserver"
    DB2 = "db2"
    GENERIC = "generic"


@dataclass
class JDBCConnectionConfig:
    """JDBC connection configuration"""
    connection_name: str
    database_type: DatabaseType
    host: str
    port: int
    database: str
    username_secret_scope: str
    username_secret_key: str
    password_secret_scope: str
    password_secret_key: str
    driver_class: Optional[str] = None
    jdbc_options: Dict[str, str] = field(default_factory=dict)
    
    def get_jdbc_url(self) -> str:
        """Generate JDBC URL based on database type"""
        if self.database_type == DatabaseType.MYSQL:
            return f"jdbc:mysql://{self.host}:{self.port}/{self.database}"
        elif self.database_type == DatabaseType.POSTGRESQL:
            return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"
        elif self.database_type == DatabaseType.ORACLE:
            return f"jdbc:oracle:thin:@{self.host}:{self.port}:{self.database}"
        elif self.database_type == DatabaseType.SQLSERVER:
            return f"jdbc:sqlserver://{self.host}:{self.port};databaseName={self.database}"
        elif self.database_type == DatabaseType.DB2:
            return f"jdbc:db2://{self.host}:{self.port}/{self.database}"
        else:
            raise ValueError(f"Unsupported database type: {self.database_type}")
    
    def get_driver_class(self) -> str:
        """Get JDBC driver class"""
        if self.driver_class:
            return self.driver_class
            
        driver_map = {
            DatabaseType.MYSQL: "com.mysql.cj.jdbc.Driver",
            DatabaseType.POSTGRESQL: "org.postgresql.Driver",
            DatabaseType.ORACLE: "oracle.jdbc.driver.OracleDriver",
            DatabaseType.SQLSERVER: "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            DatabaseType.DB2: "com.ibm.db2.jcc.DB2Driver"
        }
        return driver_map.get(self.database_type, "")


@dataclass
class TableConfig:
    """Configuration for a single table ingestion"""
    source_connection: str
    source_schema: str
    source_table: str
    target_catalog: str
    target_schema: str
    target_table: str
    load_type: LoadType = LoadType.FULL
    
    # Partitioning options
    partition_column: Optional[str] = None
    num_partitions: int = 10
    lower_bound: Optional[int] = None
    upper_bound: Optional[int] = None
    
    # Incremental loading
    watermark_column: Optional[str] = None
    watermark_type: str = "timestamp"  # timestamp or numeric
    
    # CDC options
    cdc_key_columns: List[str] = field(default_factory=list)
    cdc_delete_column: Optional[str] = None
    
    # Performance tuning
    fetch_size: int = 10000
    batch_size: int = 100000
    
    # Query options
    custom_query: Optional[str] = None
    where_clause: Optional[str] = None
    
    # Schema options
    enable_schema_evolution: bool = True
    
    # Metadata
    enabled: bool = True
    description: Optional[str] = None
    tags: Dict[str, str] = field(default_factory=dict)
    
    def get_full_source_name(self) -> str:
        """Get fully qualified source table name"""
        if self.source_schema:
            return f"{self.source_schema}.{self.source_table}"
        return self.source_table
    
    def get_full_target_name(self) -> str:
        """Get fully qualified target table name"""
        parts = []
        if self.target_catalog:
            parts.append(self.target_catalog)
        if self.target_schema:
            parts.append(self.target_schema)
        parts.append(self.target_table)
        return ".".join(parts)
    
    def to_dict(self) -> Dict:
        """Convert to dictionary"""
        return {
            "source_connection": self.source_connection,
            "source_schema": self.source_schema,
            "source_table": self.source_table,
            "target_catalog": self.target_catalog,
            "target_schema": self.target_schema,
            "target_table": self.target_table,
            "load_type": self.load_type.value,
            "partition_column": self.partition_column,
            "num_partitions": self.num_partitions,
            "watermark_column": self.watermark_column,
            "watermark_type": self.watermark_type,
            "enabled": self.enabled,
            "description": self.description,
            "tags": self.tags
        }
    
    @classmethod
    def from_dict(cls, data: Dict) -> 'TableConfig':
        """Create from dictionary"""
        load_type = LoadType(data.get("load_type", "full"))
        
        return cls(
            source_connection=data["source_connection"],
            source_schema=data.get("source_schema", ""),
            source_table=data["source_table"],
            target_catalog=data.get("target_catalog", ""),
            target_schema=data.get("target_schema", ""),
            target_table=data["target_table"],
            load_type=load_type,
            partition_column=data.get("partition_column"),
            num_partitions=data.get("num_partitions", 10),
            watermark_column=data.get("watermark_column"),
            watermark_type=data.get("watermark_type", "timestamp"),
            cdc_key_columns=data.get("cdc_key_columns", []),
            enabled=data.get("enabled", True),
            description=data.get("description"),
            tags=data.get("tags", {})
        )


@dataclass
class FrameworkConfig:
    """Overall framework configuration"""
    # Storage locations
    metadata_catalog: str = "jdbc_framework"
    metadata_schema: str = "metadata"
    checkpoint_path: str = "/dbfs/mnt/jdbc_framework/checkpoints"
    log_path: str = "/dbfs/mnt/jdbc_framework/logs"
    
    # Performance defaults
    default_num_partitions: int = 10
    default_fetch_size: int = 10000
    default_batch_size: int = 100000
    
    # Retry configuration
    max_retries: int = 3
    retry_delay_seconds: int = 60
    retry_backoff_multiplier: float = 2.0
    
    # Monitoring
    enable_metrics: bool = True
    enable_logging: bool = True
    log_level: str = "INFO"
    
    # Notifications (optional)
    enable_notifications: bool = False
    notification_webhook: Optional[str] = None
    
    def to_dict(self) -> Dict:
        """Convert to dictionary"""
        return {
            "metadata_catalog": self.metadata_catalog,
            "metadata_schema": self.metadata_schema,
            "checkpoint_path": self.checkpoint_path,
            "log_path": self.log_path,
            "default_num_partitions": self.default_num_partitions,
            "max_retries": self.max_retries,
            "enable_metrics": self.enable_metrics
        }


# Default framework configuration
DEFAULT_FRAMEWORK_CONFIG = FrameworkConfig()
