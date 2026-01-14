"""
JDBC Ingestion Framework for Databricks

A production-ready framework for ingesting data from JDBC sources into Databricks Delta Lake.

Features:
- Full, incremental, and CDC loading strategies
- Automatic partitioning and parallel processing
- Watermark management for incremental loads
- Comprehensive metrics and monitoring
- Retry logic with exponential backoff
- Connection pooling and credential management
"""

__version__ = "1.0.0"

from .config import (
    JDBCConnectionConfig,
    TableConfig,
    FrameworkConfig,
    LoadType,
    DatabaseType,
    DEFAULT_FRAMEWORK_CONFIG
)

from .connection_manager import ConnectionManager
from .watermark_manager import WatermarkManager
from .metrics import MetricsCollector
from .ingestion_engine import IngestionEngine
from .orchestrator import IngestionOrchestrator


__all__ = [
    "JDBCConnectionConfig",
    "TableConfig",
    "FrameworkConfig",
    "LoadType",
    "DatabaseType",
    "DEFAULT_FRAMEWORK_CONFIG",
    "ConnectionManager",
    "WatermarkManager",
    "MetricsCollector",
    "IngestionEngine",
    "IngestionOrchestrator"
]
