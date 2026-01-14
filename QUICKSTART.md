# JDBC Ingestion Framework - Quick Start

## What You Get

A complete, production-ready JDBC ingestion framework for Databricks with:

✅ **Full, Incremental, and CDC Loading**
✅ **Automatic Partitioning & Parallel Processing**  
✅ **Watermark Management**
✅ **Comprehensive Monitoring & Metrics**
✅ **Retry Logic with Exponential Backoff**
✅ **Support for MySQL, PostgreSQL, Oracle, SQL Server, DB2**

## 5-Minute Setup

### 1. Upload to Databricks

Upload the `jdbc_framework/` folder to `/Workspace/Libraries/jdbc_framework`

### 2. Run Setup

```python
import sys
sys.path.append('/Workspace/Libraries')

from jdbc_framework.setup import setup_framework
setup_framework()
```

### 3. Configure Connection

```python
from jdbc_framework import *

framework_config = FrameworkConfig()
orchestrator = IngestionOrchestrator(spark, framework_config)

# Add database connection
mysql_config = JDBCConnectionConfig(
    connection_name="mysql_prod",
    database_type=DatabaseType.MYSQL,
    host="your-server.com",
    port=3306,
    database="your_db",
    username_secret_scope="jdbc_secrets",
    username_secret_key="mysql_user",
    password_secret_scope="jdbc_secrets",
    password_secret_key="mysql_pass"
)

orchestrator.connection_manager.register_connection(mysql_config)
```

### 4. Ingest Your First Table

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
print(f"✓ Loaded {result['rows_loaded']} rows in {result['duration_seconds']:.1f}s")
```

## Common Use Cases

### Full Load (Daily)
```python
TableConfig(
    load_type=LoadType.FULL,
    partition_column="id",
    num_partitions=20
)
```

### Incremental Load (Every 15 min)
```python
TableConfig(
    load_type=LoadType.INCREMENTAL,
    watermark_column="updated_at",
    partition_column="id",
    num_partitions=30
)
```

### CDC with Merge
```python
TableConfig(
    load_type=LoadType.CDC,
    watermark_column="modified_at",
    cdc_key_columns=["product_id"],
    cdc_delete_column="is_deleted"
)
```

### Parallel Multi-Table
```python
configs = [config1, config2, config3, ...]
results = orchestrator.ingest_tables_parallel(configs, max_workers=4)
```

## Monitoring

```python
# View summary
summary = orchestrator.get_ingestion_summary(hours=24)

# Check failures
failed = orchestrator.get_failed_jobs(hours=24)

# Query metrics
spark.sql("""
    SELECT * FROM jdbc_framework.metadata.ingestion_metrics
    WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
""").display()
```

## File Structure

```
jdbc_framework/
├── __init__.py              # Main exports
├── config.py                # Configuration classes
├── connection_manager.py    # JDBC connection handling
├── ingestion_engine.py      # Core extraction & loading
├── watermark_manager.py     # Incremental load tracking
├── metrics.py               # Job metrics & monitoring
├── orchestrator.py          # Multi-table orchestration
└── setup.py                 # Installation script

examples/
└── usage_examples.py        # Complete usage examples

deployment/
└── databricks_job_config.json  # Job configuration template

README.md                    # Full documentation
DEPLOYMENT.md                # Deployment guide
requirements.txt             # Dependencies
```

## Next Steps

1. **Review** the full documentation in `README.md`
2. **Check** usage examples in `examples/usage_examples.py`
3. **Configure** your database connections and secrets
4. **Test** with a single small table
5. **Scale** to multiple tables with parallel ingestion
6. **Schedule** with Databricks Jobs (see `DEPLOYMENT.md`)
7. **Monitor** using built-in metrics and views

## Support

- Full Documentation: `README.md`
- Deployment Guide: `DEPLOYMENT.md`
- Usage Examples: `examples/usage_examples.py`
- Issues: Contact your data engineering team

---

**Happy Ingesting! 🚀**
