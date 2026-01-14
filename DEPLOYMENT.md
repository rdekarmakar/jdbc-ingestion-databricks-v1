# JDBC Ingestion Framework - Deployment Guide

## Prerequisites

- Databricks workspace with Unity Catalog enabled
- Cluster with Databricks Runtime 13.3 LTS or higher
- Access to source JDBC databases
- Databricks Secrets configured for database credentials

## Step 1: Upload Framework Code

### Option A: Using Databricks CLI

```bash
# Install Databricks CLI
pip install databricks-cli

# Configure authentication
databricks configure --token

# Upload framework
databricks workspace import_dir jdbc_framework /Workspace/Libraries/jdbc_framework --overwrite
```

### Option B: Using Databricks UI

1. Go to Workspace in Databricks UI
2. Navigate to `/Workspace/Libraries/`
3. Create folder `jdbc_framework`
4. Upload all Python files from `jdbc_framework/` directory

## Step 2: Configure Secrets

```bash
# Create secret scope
databricks secrets create-scope --scope jdbc_secrets

# Add database credentials
databricks secrets put --scope jdbc_secrets --key mysql_username --string-value "your_username"
databricks secrets put --scope jdbc_secrets --key mysql_password --string-value "your_password"
databricks secrets put --scope jdbc_secrets --key postgres_username --string-value "your_username"
databricks secrets put --scope jdbc_secrets --key postgres_password --string-value "your_password"
```

## Step 3: Install JDBC Drivers

### MySQL Driver

```bash
wget https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.33/mysql-connector-java-8.0.33.jar
databricks fs cp mysql-connector-java-8.0.33.jar dbfs:/FileStore/jars/
```

### PostgreSQL Driver

```bash
wget https://jdbc.postgresql.org/download/postgresql-42.6.0.jar
databricks fs cp postgresql-42.6.0.jar dbfs:/FileStore/jars/
```

### Configure Cluster Libraries

1. Go to Compute → Your Cluster → Libraries
2. Click "Install New"
3. Select "DBFS/S3"
4. Enter path: `dbfs:/FileStore/jars/mysql-connector-java-8.0.33.jar`
5. Repeat for PostgreSQL and other drivers

## Step 4: Run Setup Script

Create a notebook with:

```python
# Add framework to Python path
import sys
sys.path.append('/Workspace/Libraries')

# Import and run setup
from jdbc_framework.setup import setup_framework, verify_setup

# Initialize framework
setup_framework(
    catalog="jdbc_framework",
    schema="metadata",
    create_catalog=True
)

# Verify installation
verify_setup()
```

## Step 5: Configure First Table

```python
from jdbc_framework import (
    IngestionOrchestrator,
    JDBCConnectionConfig,
    TableConfig,
    FrameworkConfig,
    LoadType,
    DatabaseType
)

# Initialize
framework_config = FrameworkConfig()
orchestrator = IngestionOrchestrator(spark, framework_config)

# Register connection
mysql_config = JDBCConnectionConfig(
    connection_name="mysql_prod",
    database_type=DatabaseType.MYSQL,
    host="your-mysql-server.com",
    port=3306,
    database="your_database",
    username_secret_scope="jdbc_secrets",
    username_secret_key="mysql_username",
    password_secret_scope="jdbc_secrets",
    password_secret_key="mysql_password"
)
orchestrator.connection_manager.register_connection(mysql_config)

# Test connection
orchestrator.connection_manager.test_connection("mysql_prod")

# Configure first table
config = TableConfig(
    source_connection="mysql_prod",
    source_schema="sales",
    source_table="customers",
    target_catalog="main",
    target_schema="bronze",
    target_table="customers",
    load_type=LoadType.FULL,
    partition_column="customer_id",
    num_partitions=10
)

# Register and run
orchestrator.register_table_config(config)
result = orchestrator.ingest_table(config)

print(f"Status: {result['status']}")
print(f"Rows: {result.get('rows_loaded', 0)}")
```

## Step 6: Create Databricks Job

### Using UI

1. Go to Workflows → Create Job
2. Configure task:
   - Task name: `ingest_all_tables`
   - Type: Notebook
   - Path: `/path/to/your/ingestion_notebook`
   - Cluster: Select or create cluster
3. Add schedule (e.g., every 6 hours)
4. Configure email notifications
5. Save and run

### Using CLI

```bash
# Update databricks_job_config.json with your cluster ID and paths
databricks jobs create --json-file deployment/databricks_job_config.json
```

## Step 7: Monitor

```python
# View recent jobs
summary = orchestrator.get_ingestion_summary(hours=24)
print(summary)

# Check failed jobs
failed = orchestrator.get_failed_jobs(hours=24)
for job in failed:
    print(f"{job['source_table']}: {job['error_message']}")
```

## Verification Checklist

- [ ] Framework uploaded to Databricks workspace
- [ ] Secrets configured for all database connections
- [ ] JDBC drivers installed on cluster
- [ ] Setup script executed successfully
- [ ] Test connection successful
- [ ] First table ingestion completed
- [ ] Databricks job created and scheduled
- [ ] Monitoring views accessible
- [ ] Email notifications configured

## Troubleshooting

### Connection Timeout

```python
# Increase timeout in JDBC options
mysql_config.jdbc_options = {
    "connectionTimeout": "60000",
    "socketTimeout": "120000"
}
```

### Driver Not Found

Ensure JDBC driver is:
1. Uploaded to DBFS
2. Added to cluster libraries
3. Cluster restarted after adding library

### Permission Denied

Check Unity Catalog permissions:
```sql
GRANT CREATE TABLE ON SCHEMA jdbc_framework.metadata TO `your_service_principal`;
GRANT SELECT, MODIFY ON TABLE jdbc_framework.metadata.* TO `your_service_principal`;
```

### Out of Memory

Adjust partition settings:
```python
config.num_partitions = 40  # Increase for more parallelism
config.fetch_size = 5000    # Decrease to reduce memory per partition
```

## Production Recommendations

1. **Use Job Clusters** for scheduled jobs (auto-start/stop)
2. **Enable Auto-scaling** for variable workloads
3. **Set up Alerts** for failed jobs
4. **Regular Monitoring** of metrics tables
5. **Optimize Delta Tables** weekly
6. **Archive Old Metrics** monthly
7. **Review Watermarks** for incremental loads
8. **Test Restores** from backups quarterly

## Support

For issues:
1. Check logs in `dbfs:/mnt/jdbc_framework/logs/`
2. Query metrics table for error details
3. Review Spark UI for performance issues
4. Contact: data-engineering@company.com
