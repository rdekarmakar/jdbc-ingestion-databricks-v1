# Databricks notebook source
# MAGIC %md
# MAGIC # JDBC Ingestion Framework - Usage Examples
# MAGIC 
# MAGIC This notebook demonstrates how to use the JDBC Ingestion Framework for various scenarios.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and Initialization

# COMMAND ----------

# Import the framework
from jdbc_framework import (
    IngestionOrchestrator,
    JDBCConnectionConfig,
    TableConfig,
    FrameworkConfig,
    LoadType,
    DatabaseType
)

# Initialize Spark session
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

# Configure framework
framework_config = FrameworkConfig(
    metadata_catalog="jdbc_framework",
    metadata_schema="metadata",
    checkpoint_path="/mnt/jdbc_framework/checkpoints",
    log_path="/mnt/jdbc_framework/logs",
    max_retries=3,
    enable_metrics=True
)

# Initialize orchestrator
orchestrator = IngestionOrchestrator(spark, framework_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Register Database Connections

# COMMAND ----------

# Register MySQL connection
mysql_config = JDBCConnectionConfig(
    connection_name="mysql_prod",
    database_type=DatabaseType.MYSQL,
    host="mysql-server.example.com",
    port=3306,
    database="production_db",
    username_secret_scope="jdbc_secrets",
    username_secret_key="mysql_username",
    password_secret_scope="jdbc_secrets",
    password_secret_key="mysql_password",
    jdbc_options={
        "useSSL": "true",
        "serverTimezone": "UTC"
    }
)

orchestrator.connection_manager.register_connection(mysql_config)

# COMMAND ----------

# Register PostgreSQL connection
postgres_config = JDBCConnectionConfig(
    connection_name="postgres_crm",
    database_type=DatabaseType.POSTGRESQL,
    host="postgres-server.example.com",
    port=5432,
    database="crm_db",
    username_secret_scope="jdbc_secrets",
    username_secret_key="postgres_username",
    password_secret_scope="jdbc_secrets",
    password_secret_key="postgres_password"
)

orchestrator.connection_manager.register_connection(postgres_config)

# COMMAND ----------

# Test connection
orchestrator.connection_manager.test_connection("mysql_prod")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Configure Table Ingestion - Full Load

# COMMAND ----------

# Full load configuration for customers table
customers_config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="customers",
    target_catalog="main",
    target_schema="bronze",
    target_table="customers",
    load_type=LoadType.FULL,
    partition_column="customer_id",
    num_partitions=20,
    fetch_size=10000,
    description="Customer master data - full load daily"
)

# Register the configuration
config_id = orchestrator.register_table_config(customers_config)
print(f"Registered config: {config_id}")

# COMMAND ----------

# Execute single table ingestion
result = orchestrator.ingest_table(customers_config)
print(f"Status: {result['status']}")
print(f"Rows loaded: {result.get('rows_loaded', 0)}")
print(f"Duration: {result.get('duration_seconds', 0):.2f} seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Incremental Load Configuration

# COMMAND ----------

# Incremental load for orders table
orders_config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="orders",
    target_catalog="main",
    target_schema="bronze",
    target_table="orders",
    load_type=LoadType.INCREMENTAL,
    watermark_column="updated_at",
    watermark_type="timestamp",
    partition_column="order_id",
    num_partitions=30,
    description="Orders - incremental load every 15 minutes"
)

orchestrator.register_table_config(orders_config)

# Run incremental load
result = orchestrator.ingest_table(orders_config)
print(f"Incremental load completed: {result['status']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Custom Query Configuration

# COMMAND ----------

# Use custom query for complex filtering
custom_query_config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="transactions",
    target_catalog="main",
    target_schema="bronze",
    target_table="large_transactions",
    load_type=LoadType.FULL,
    custom_query="""
        SELECT 
            t.*,
            c.customer_name,
            c.customer_tier
        FROM sales.transactions t
        JOIN sales.customers c ON t.customer_id = c.customer_id
        WHERE t.amount > 10000
            AND t.transaction_date >= DATE_SUB(CURRENT_DATE, INTERVAL 90 DAY)
    """,
    description="Large transactions with customer info - last 90 days"
)

orchestrator.register_table_config(custom_query_config)
result = orchestrator.ingest_table(custom_query_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Parallel Ingestion of Multiple Tables

# COMMAND ----------

# Configure multiple tables
table_configs = [
    TableConfig(
        source_connection="postgres_crm",
        source_schema="public",
        source_table="accounts",
        target_catalog="main",
        target_schema="bronze",
        target_table="crm_accounts",
        load_type=LoadType.INCREMENTAL,
        watermark_column="modified_date",
        partition_column="account_id",
        num_partitions=15
    ),
    TableConfig(
        source_connection="postgres_crm",
        source_schema="public",
        source_table="contacts",
        target_catalog="main",
        target_schema="bronze",
        target_table="crm_contacts",
        load_type=LoadType.INCREMENTAL,
        watermark_column="modified_date",
        partition_column="contact_id",
        num_partitions=20
    ),
    TableConfig(
        source_connection="postgres_crm",
        source_schema="public",
        source_table="opportunities",
        target_catalog="main",
        target_schema="bronze",
        target_table="crm_opportunities",
        load_type=LoadType.INCREMENTAL,
        watermark_column="modified_date",
        partition_column="opportunity_id",
        num_partitions=10
    )
]

# Register all configs
for config in table_configs:
    orchestrator.register_table_config(config)

# Run parallel ingestion with 4 workers
results = orchestrator.ingest_tables_parallel(table_configs, max_workers=4)

# Print summary
for result in results:
    print(f"{result['source_table']}: {result['status']} - {result.get('rows_loaded', 0)} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Ingest All Enabled Tables

# COMMAND ----------

# Ingest all tables that have enabled=True
results = orchestrator.ingest_all_enabled(max_workers=5)

# Show summary
success_count = sum(1 for r in results if r['status'] == 'SUCCESS')
failed_count = sum(1 for r in results if r['status'] == 'FAILED')

print(f"Total jobs: {len(results)}")
print(f"Successful: {success_count}")
print(f"Failed: {failed_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Monitor Jobs and Metrics

# COMMAND ----------

# Get summary of last 24 hours
summary = orchestrator.get_ingestion_summary(hours=24)

print("Last 24 Hours Summary:")
print(f"Total jobs: {summary.get('total_jobs', 0)}")
print(f"Success rate: {summary.get('successful_jobs', 0) / max(summary.get('total_jobs', 1), 1) * 100:.1f}%")
print(f"Average duration: {summary.get('avg_duration_seconds', 0):.2f} seconds")
print(f"Total rows loaded: {summary.get('total_rows_loaded', 0):,}")

# COMMAND ----------

# Get failed jobs
failed_jobs = orchestrator.get_failed_jobs(hours=24)

if failed_jobs:
    print(f"Found {len(failed_jobs)} failed jobs:")
    for job in failed_jobs:
        print(f"  - {job['source_table']}: {job['error_message']}")
else:
    print("No failed jobs in the last 24 hours")

# COMMAND ----------

# Query metrics table directly
spark.sql(f"""
    SELECT 
        source_table,
        status,
        COUNT(*) as job_count,
        AVG(duration_seconds) as avg_duration,
        SUM(rows_loaded) as total_rows
    FROM {framework_config.metadata_catalog}.{framework_config.metadata_schema}.ingestion_metrics
    WHERE start_time >= current_timestamp() - INTERVAL 7 DAYS
    GROUP BY source_table, status
    ORDER BY total_rows DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Watermark Management

# COMMAND ----------

# View current watermarks
watermarks = orchestrator.watermark_manager.get_all_watermarks("mysql_prod")

for wm in watermarks:
    print(f"{wm['source_table']}.{wm['watermark_column']}: {wm['watermark_value']}")

# COMMAND ----------

# Reset watermark for a specific table (force full reload)
orchestrator.watermark_manager.reset_watermark(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="orders",
    watermark_column="updated_at"
)

print("Watermark reset - next run will load all data")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Advanced: CDC with Merge

# COMMAND ----------

# CDC configuration with merge
cdc_config = TableConfig(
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
    num_partitions=10,
    description="Product catalog with CDC"
)

orchestrator.register_table_config(cdc_config)
result = orchestrator.ingest_table(cdc_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Optimize Target Tables

# COMMAND ----------

# Optimize Delta tables periodically
spark.sql("OPTIMIZE main.bronze.customers ZORDER BY (customer_id)")
spark.sql("OPTIMIZE main.bronze.orders ZORDER BY (order_date, customer_id)")

# Vacuum old files (careful with time travel requirements)
# spark.sql("VACUUM main.bronze.customers RETAIN 168 HOURS")  # 7 days

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Error Handling and Debugging

# COMMAND ----------

# Test connection before ingestion
try:
    if not orchestrator.connection_manager.test_connection("mysql_prod"):
        print("Connection test failed!")
except Exception as e:
    print(f"Error: {e}")

# COMMAND ----------

# Get table metadata
metadata = orchestrator.connection_manager.get_table_metadata(
    connection_name="mysql_prod",
    schema="sales",
    table="customers"
)

print(f"Table: {metadata['table_name']}")
print(f"Columns: {metadata['column_count']}")
for col in metadata['columns'][:5]:  # Show first 5 columns
    print(f"  - {col['name']}: {col['type']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 13. Disable/Enable Table Configurations

# COMMAND ----------

# Disable a table from automatic ingestion
spark.sql(f"""
    UPDATE {framework_config.metadata_catalog}.{framework_config.metadata_schema}.table_configs
    SET enabled = false
    WHERE source_table = 'old_table'
""")

# Re-enable
spark.sql(f"""
    UPDATE {framework_config.metadata_catalog}.{framework_config.metadata_schema}.table_configs
    SET enabled = true
    WHERE source_table = 'customers'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 14. Schedule with Databricks Jobs
# MAGIC 
# MAGIC Create a Databricks Job with this configuration:
# MAGIC 
# MAGIC ```json
# MAGIC {
# MAGIC   "name": "JDBC Ingestion - All Tables",
# MAGIC   "tasks": [{
# MAGIC     "task_key": "ingest_all",
# MAGIC     "notebook_task": {
# MAGIC       "notebook_path": "/path/to/ingestion_notebook",
# MAGIC       "base_parameters": {
# MAGIC         "max_workers": "6"
# MAGIC       }
# MAGIC     },
# MAGIC     "new_cluster": {
# MAGIC       "spark_version": "13.3.x-scala2.12",
# MAGIC       "node_type_id": "i3.xlarge",
# MAGIC       "num_workers": 4
# MAGIC     },
# MAGIC     "timeout_seconds": 7200
# MAGIC   }],
# MAGIC   "schedule": {
# MAGIC     "quartz_cron_expression": "0 */15 * * * ?",
# MAGIC     "timezone_id": "UTC"
# MAGIC   }
# MAGIC }
# MAGIC ```
