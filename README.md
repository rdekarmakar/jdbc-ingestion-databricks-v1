# JDBC Ingestion Framework for Databricks

A production-ready, enterprise-grade framework for ingesting data from JDBC sources into Databricks Delta Lake with support for full loads, incremental updates, and change data capture (CDC).

## Features

### Core Capabilities
- ✅ **Multiple Load Types**: Full, Incremental, and CDC
- ✅ **Intelligent Partitioning**: Automatic parallel extraction across executors
- ✅ **Watermark Management**: Track and resume incremental loads
- ✅ **Connection Pooling**: Efficient JDBC connection management
- ✅ **Retry Logic**: Exponential backoff for transient failures
- ✅ **Metrics & Monitoring**: Comprehensive job tracking and statistics
- ✅ **Schema Evolution**: Automatic schema change handling
- ✅ **Parallel Processing**: Multi-threaded orchestration

### Supported Databases
- MySQL / MariaDB
- PostgreSQL
- Oracle
- Microsoft SQL Server
- IBM DB2
- Any JDBC-compatible database

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Databricks Workspace                      │
│                                                               │
│  ┌─────────────────────────────────────────────────────┐   │
│  │         IngestionOrchestrator                        │   │
│  │  - Manages multiple table ingestions                 │   │
│  │  - Parallel execution with ThreadPoolExecutor        │   │
│  │  - Retry logic & error handling                      │   │
│  └──────────────┬──────────────────────────────────────┘   │
│                 │                                            │
│  ┌──────────────▼──────────────────────────────────────┐   │
│  │         IngestionEngine                              │   │
│  │  - Full/Incremental/CDC extraction                   │   │
│  │  - Delta Lake loading with MERGE support            │   │
│  └──────────────┬──────────────────────────────────────┘   │
│                 │                                            │
│  ┌──────────────▼──────────────────────────────────────┐   │
│  │         ConnectionManager                            │   │
│  │  - JDBC connection pooling                           │   │
│  │  - Credentials from Databricks Secrets               │   │
│  └──────────────┬──────────────────────────────────────┘   │
│                 │                                            │
└─────────────────┼────────────────────────────────────────────┘
                  │
                  ▼
         ┌────────────────┐
         │  Source JDBC   │
         │   Databases    │
         └────────────────┘
```

## Installation

### 1. Upload Framework to Databricks

```bash
# Clone or download this repository
git clone <repository-url>

# Upload to Databricks workspace
databricks workspace import_dir jdbc_framework /Workspace/Libraries/jdbc_framework
```

### 2. Install JDBC Drivers

Upload the required JDBC drivers to Databricks:

```python
# For MySQL
%sh wget https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.33/mysql-connector-java-8.0.33.jar -P /dbfs/FileStore/jars/

# For PostgreSQL
%sh wget https://jdbc.postgresql.org/download/postgresql-42.6.0.jar -P /dbfs/FileStore/jars/
```

Configure cluster to use the drivers:
- Cluster Configuration → Libraries → Install New
- Add JAR from DBFS path

### 3. Setup Secrets

Store database credentials in Databricks Secrets:

```bash
# Create secret scope
databricks secrets create-scope --scope jdbc_secrets

# Add credentials
databricks secrets put --scope jdbc_secrets --key mysql_username
databricks secrets put --scope jdbc_secrets --key mysql_password
```

## Quick Start

### 1. Initialize Framework

```python
from jdbc_framework import (
    IngestionOrchestrator,
    JDBCConnectionConfig,
    TableConfig,
    FrameworkConfig,
    LoadType,
    DatabaseType
)

# Configure framework
framework_config = FrameworkConfig(
    metadata_catalog="jdbc_framework",
    metadata_schema="metadata",
    max_retries=3
)

# Initialize orchestrator
orchestrator = IngestionOrchestrator(spark, framework_config)
```

### 2. Register Database Connection

```python
mysql_config = JDBCConnectionConfig(
    connection_name="mysql_prod",
    database_type=DatabaseType.MYSQL,
    host="mysql-server.example.com",
    port=3306,
    database="production_db",
    username_secret_scope="jdbc_secrets",
    username_secret_key="mysql_username",
    password_secret_scope="jdbc_secrets",
    password_secret_key="mysql_password"
)

orchestrator.connection_manager.register_connection(mysql_config)
```

### 3. Configure Table Ingestion

```python
# Full load
config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="customers",
    target_catalog="main",
    target_schema="bronze",
    target_table="customers",
    load_type=LoadType.FULL,
    partition_column="customer_id",
    num_partitions=20
)

# Execute ingestion
result = orchestrator.ingest_table(config)
```

### 4. Incremental Loading

```python
config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="orders",
    target_catalog="main",
    target_schema="bronze",
    target_table="orders",
    load_type=LoadType.INCREMENTAL,
    watermark_column="updated_at",
    partition_column="order_id",
    num_partitions=30
)

result = orchestrator.ingest_table(config)
```

## Configuration Reference

### JDBCConnectionConfig

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| connection_name | str | Yes | Unique identifier for connection |
| database_type | DatabaseType | Yes | Type of database (MYSQL, POSTGRESQL, etc.) |
| host | str | Yes | Database server hostname |
| port | int | Yes | Database server port |
| database | str | Yes | Database name |
| username_secret_scope | str | Yes | Databricks secret scope for username |
| username_secret_key | str | Yes | Secret key for username |
| password_secret_scope | str | Yes | Databricks secret scope for password |
| password_secret_key | str | Yes | Secret key for password |
| driver_class | str | No | Custom JDBC driver class (auto-detected) |
| jdbc_options | dict | No | Additional JDBC connection options |

### TableConfig

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| source_connection | str | Yes | Connection name to use |
| source_schema | str | Yes | Source schema name |
| source_table | str | Yes | Source table name |
| target_catalog | str | Yes | Target Unity Catalog |
| target_schema | str | Yes | Target schema |
| target_table | str | Yes | Target table name |
| load_type | LoadType | No | FULL, INCREMENTAL, or CDC (default: FULL) |
| partition_column | str | No | Column for parallel partitioning |
| num_partitions | int | No | Number of partitions (default: 10) |
| watermark_column | str | No | Column for incremental tracking (required for INCREMENTAL) |
| watermark_type | str | No | "timestamp" or "numeric" (default: timestamp) |
| cdc_key_columns | list | No | Key columns for CDC merge (required for CDC) |
| fetch_size | int | No | JDBC fetch size (default: 10000) |
| custom_query | str | No | Custom SQL query instead of table |
| where_clause | str | No | WHERE clause filter |
| enable_schema_evolution | bool | No | Allow schema changes (default: True) |

### FrameworkConfig

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| metadata_catalog | str | "jdbc_framework" | Catalog for framework metadata |
| metadata_schema | str | "metadata" | Schema for framework metadata |
| checkpoint_path | str | "/dbfs/mnt/jdbc_framework/checkpoints" | Checkpoint storage path |
| log_path | str | "/dbfs/mnt/jdbc_framework/logs" | Log storage path |
| max_retries | int | 3 | Maximum retry attempts |
| retry_delay_seconds | int | 60 | Initial retry delay |
| retry_backoff_multiplier | float | 2.0 | Exponential backoff multiplier |
| enable_metrics | bool | True | Enable metrics collection |

## Usage Patterns

### Pattern 1: Single Table Full Load

```python
config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="customers",
    target_catalog="main",
    target_schema="bronze",
    target_table="customers",
    load_type=LoadType.FULL,
    partition_column="customer_id",
    num_partitions=20
)

result = orchestrator.ingest_table(config)
print(f"Loaded {result['rows_loaded']} rows in {result['duration_seconds']}s")
```

### Pattern 2: Incremental Load with Watermark

```python
config = TableConfig(
    source_connection="postgres_crm",
    source_schema="public",
    source_table="contacts",
    target_catalog="main",
    target_schema="bronze",
    target_table="crm_contacts",
    load_type=LoadType.INCREMENTAL,
    watermark_column="modified_date",
    watermark_type="timestamp",
    partition_column="contact_id",
    num_partitions=15
)

# First run loads all data
result = orchestrator.ingest_table(config)

# Subsequent runs only load new/changed records
result = orchestrator.ingest_table(config)
```

### Pattern 3: Parallel Multi-Table Ingestion

```python
configs = [
    TableConfig(...),  # Table 1
    TableConfig(...),  # Table 2
    TableConfig(...),  # Table 3
]

# Register all configs
for config in configs:
    orchestrator.register_table_config(config)

# Ingest in parallel with 4 workers
results = orchestrator.ingest_tables_parallel(configs, max_workers=4)
```

### Pattern 4: CDC with Merge

```python
config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="products",
    target_catalog="main",
    target_schema="bronze",
    target_table="products",
    load_type=LoadType.CDC,
    watermark_column="modified_at",
    cdc_key_columns=["product_id"],
    cdc_delete_column="is_deleted",
    partition_column="product_id",
    num_partitions=10
)

result = orchestrator.ingest_table(config)
```

### Pattern 5: Custom Query

```python
config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="transactions",
    target_catalog="main",
    target_schema="bronze",
    target_table="large_transactions",
    custom_query="""
        SELECT 
            t.*,
            c.customer_name
        FROM sales.transactions t
        JOIN sales.customers c ON t.customer_id = c.customer_id
        WHERE t.amount > 10000
    """
)

result = orchestrator.ingest_table(config)
```

## Monitoring & Metrics

### View Job Statistics

```python
# Get 24-hour summary
summary = orchestrator.get_ingestion_summary(hours=24)
print(f"Total jobs: {summary['total_jobs']}")
print(f"Success rate: {summary['successful_jobs'] / summary['total_jobs'] * 100:.1f}%")
```

### Query Metrics Table

```sql
SELECT 
    source_table,
    COUNT(*) as job_count,
    AVG(duration_seconds) as avg_duration,
    SUM(rows_loaded) as total_rows,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failures
FROM jdbc_framework.metadata.ingestion_metrics
WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
GROUP BY source_table
ORDER BY total_rows DESC
```

### View Failed Jobs

```python
failed_jobs = orchestrator.get_failed_jobs(hours=24)
for job in failed_jobs:
    print(f"{job['source_table']}: {job['error_message']}")
```

### Watermark Management

```python
# View all watermarks
watermarks = orchestrator.watermark_manager.get_all_watermarks()

# Reset watermark (force full reload)
orchestrator.watermark_manager.reset_watermark(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="orders",
    watermark_column="updated_at"
)
```

## Production Deployment

### 1. Create Databricks Job

```json
{
  "name": "JDBC Ingestion - Scheduled",
  "tasks": [{
    "task_key": "ingest_all_tables",
    "notebook_task": {
      "notebook_path": "/path/to/ingestion_notebook",
      "base_parameters": {
        "max_workers": "6"
      }
    },
    "new_cluster": {
      "spark_version": "13.3.x-scala2.12",
      "node_type_id": "i3.xlarge",
      "num_workers": 4,
      "spark_conf": {
        "spark.sql.adaptive.enabled": "true"
      }
    }
  }],
  "schedule": {
    "quartz_cron_expression": "0 */15 * * * ?",
    "timezone_id": "UTC"
  },
  "email_notifications": {
    "on_failure": ["data-team@company.com"]
  }
}
```

### 2. Cluster Sizing Guidelines

| Data Volume | Workers | Node Type | Partitions per Table |
|-------------|---------|-----------|----------------------|
| < 1 GB | 2-4 | Standard_DS3_v2 | 10-20 |
| 1-10 GB | 4-8 | Standard_DS4_v2 | 20-40 |
| 10-100 GB | 8-16 | i3.xlarge | 40-80 |
| > 100 GB | 16+ | i3.2xlarge | 80-160 |

### 3. Best Practices

**Performance:**
- Use partition columns with good data distribution
- Set num_partitions based on data size (aim for 64-128 MB per partition)
- Use fetch_size = 10000-50000 for large tables
- Enable adaptive query execution

**Reliability:**
- Always use incremental loading for large, frequently updated tables
- Set appropriate retry delays and backoff
- Monitor failed jobs daily
- Keep watermark history for debugging

**Maintenance:**
- Run OPTIMIZE on Delta tables weekly
- VACUUM old files after 7+ days
- Archive metrics older than 90 days
- Review and update partition strategies quarterly

**Security:**
- Store all credentials in Databricks Secrets
- Use service principals for production jobs
- Enable audit logging
- Implement least-privilege access

## Troubleshooting

### Connection Issues

```python
# Test connection
orchestrator.connection_manager.test_connection("mysql_prod")

# Get detailed error
try:
    result = orchestrator.ingest_table(config)
except Exception as e:
    print(f"Error: {e}")
    import traceback
    traceback.print_exc()
```

### Performance Issues

```python
# Check partition bounds
lower, upper = orchestrator.connection_manager.get_partition_bounds(
    "mysql_prod", "sales", "orders", "order_id"
)
print(f"Range: {lower} to {upper}")

# Adjust partitioning
config.num_partitions = 40  # Increase for better parallelism
config.fetch_size = 50000   # Increase for fewer round trips
```

### Watermark Issues

```python
# View current watermark
watermark = orchestrator.watermark_manager.get_watermark(
    "mysql_prod", "sales", "orders", "updated_at"
)
print(f"Current watermark: {watermark}")

# Reset if needed
orchestrator.watermark_manager.reset_watermark(
    "mysql_prod", "sales", "orders", "updated_at"
)
```

## Contributing

Contributions are welcome! Please follow these guidelines:

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Submit a pull request

## License

[Your License Here]

## Support

For issues and questions:
- GitHub Issues: [Link]
- Email: data-engineering@company.com
- Slack: #data-ingestion

## Changelog

### Version 1.0.0
- Initial release
- Support for MySQL, PostgreSQL, Oracle, SQL Server, DB2
- Full, incremental, and CDC loading
- Parallel orchestration
- Comprehensive monitoring
