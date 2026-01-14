"""
JDBC Ingestion Framework - Setup Script
Run this script in Databricks to initialize the framework
"""

from pyspark.sql import SparkSession


def setup_framework(
    catalog: str = "jdbc_framework",
    schema: str = "metadata",
    create_catalog: bool = True
):
    """
    Initialize the JDBC Ingestion Framework
    
    Args:
        catalog: Name of the Unity Catalog to use
        schema: Name of the schema for metadata tables
        create_catalog: Whether to create the catalog if it doesn't exist
    """
    
    spark = SparkSession.builder.getOrCreate()
    
    print("=" * 60)
    print("JDBC Ingestion Framework - Setup")
    print("=" * 60)
    
    # Create catalog if needed
    if create_catalog:
        print(f"\n1. Creating catalog: {catalog}")
        try:
            spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
            print(f"   ✓ Catalog '{catalog}' ready")
        except Exception as e:
            print(f"   ✗ Error creating catalog: {e}")
            return False
    
    # Create schema
    print(f"\n2. Creating schema: {catalog}.{schema}")
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        print(f"   ✓ Schema '{schema}' ready")
    except Exception as e:
        print(f"   ✗ Error creating schema: {e}")
        return False
    
    # Create watermarks table
    print(f"\n3. Creating watermarks table")
    try:
        spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{schema}.watermarks (
            source_connection STRING,
            source_schema STRING,
            source_table STRING,
            watermark_column STRING,
            watermark_value STRING,
            watermark_type STRING,
            last_updated_timestamp TIMESTAMP,
            PRIMARY KEY (source_connection, source_schema, source_table, watermark_column)
        ) USING DELTA
        """)
        print(f"   ✓ Watermarks table created")
    except Exception as e:
        print(f"   ✗ Error creating watermarks table: {e}")
        return False
    
    # Create metrics table
    print(f"\n4. Creating metrics table")
    try:
        spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{schema}.ingestion_metrics (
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
        """)
        print(f"   ✓ Metrics table created")
    except Exception as e:
        print(f"   ✗ Error creating metrics table: {e}")
        return False
    
    # Create table configs table
    print(f"\n5. Creating table configs table")
    try:
        spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{schema}.table_configs (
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
        """)
        print(f"   ✓ Table configs table created")
    except Exception as e:
        print(f"   ✗ Error creating table configs table: {e}")
        return False
    
    # Create monitoring views
    print(f"\n6. Creating monitoring views")
    try:
        # Daily summary view
        spark.sql(f"""
        CREATE OR REPLACE VIEW {catalog}.{schema}.daily_ingestion_summary AS
        SELECT 
            DATE(start_time) as ingestion_date,
            source_connection,
            COUNT(*) as total_jobs,
            SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successful_jobs,
            SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_jobs,
            AVG(duration_seconds) as avg_duration_seconds,
            SUM(rows_loaded) as total_rows_loaded,
            SUM(bytes_written) as total_bytes_written
        FROM {catalog}.{schema}.ingestion_metrics
        GROUP BY DATE(start_time), source_connection
        ORDER BY ingestion_date DESC, source_connection
        """)
        
        # Failed jobs view
        spark.sql(f"""
        CREATE OR REPLACE VIEW {catalog}.{schema}.recent_failed_jobs AS
        SELECT 
            job_id,
            source_connection,
            source_table,
            target_table,
            start_time,
            duration_seconds,
            error_message
        FROM {catalog}.{schema}.ingestion_metrics
        WHERE status = 'FAILED'
            AND start_time >= current_timestamp() - INTERVAL 7 DAYS
        ORDER BY start_time DESC
        """)
        
        # Table performance view
        spark.sql(f"""
        CREATE OR REPLACE VIEW {catalog}.{schema}.table_performance AS
        SELECT 
            source_table,
            COUNT(*) as total_runs,
            SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successful_runs,
            AVG(duration_seconds) as avg_duration_seconds,
            AVG(rows_loaded) as avg_rows_loaded,
            MAX(start_time) as last_run_time,
            MAX(CASE WHEN status = 'SUCCESS' THEN start_time END) as last_success_time
        FROM {catalog}.{schema}.ingestion_metrics
        WHERE start_time >= current_timestamp() - INTERVAL 30 DAYS
        GROUP BY source_table
        ORDER BY total_runs DESC
        """)
        
        print(f"   ✓ Monitoring views created")
    except Exception as e:
        print(f"   ✗ Error creating views: {e}")
        return False
    
    # Create directories
    print(f"\n7. Creating storage directories")
    try:
        import os
        
        directories = [
            "/dbfs/mnt/jdbc_framework/checkpoints",
            "/dbfs/mnt/jdbc_framework/logs"
        ]
        
        for directory in directories:
            os.makedirs(directory, exist_ok=True)
        
        print(f"   ✓ Storage directories created")
    except Exception as e:
        print(f"   ✗ Error creating directories: {e}")
        print(f"   Note: You may need to create mount points manually")
    
    print("\n" + "=" * 60)
    print("Setup completed successfully!")
    print("=" * 60)
    print(f"\nMetadata location: {catalog}.{schema}")
    print(f"Tables created:")
    print(f"  - {catalog}.{schema}.watermarks")
    print(f"  - {catalog}.{schema}.ingestion_metrics")
    print(f"  - {catalog}.{schema}.table_configs")
    print(f"\nViews created:")
    print(f"  - {catalog}.{schema}.daily_ingestion_summary")
    print(f"  - {catalog}.{schema}.recent_failed_jobs")
    print(f"  - {catalog}.{schema}.table_performance")
    print(f"\nNext steps:")
    print(f"  1. Configure Databricks Secrets for database credentials")
    print(f"  2. Upload JDBC drivers to your cluster")
    print(f"  3. Review the usage examples in examples/usage_examples.py")
    print("=" * 60)
    
    return True


def verify_setup(catalog: str = "jdbc_framework", schema: str = "metadata"):
    """Verify that the framework is set up correctly"""
    
    spark = SparkSession.builder.getOrCreate()
    
    print("\n" + "=" * 60)
    print("Verifying Framework Setup")
    print("=" * 60)
    
    tables_to_check = [
        f"{catalog}.{schema}.watermarks",
        f"{catalog}.{schema}.ingestion_metrics",
        f"{catalog}.{schema}.table_configs"
    ]
    
    all_ok = True
    
    for table in tables_to_check:
        try:
            count = spark.table(table).count()
            print(f"✓ {table} - OK ({count} rows)")
        except Exception as e:
            print(f"✗ {table} - FAILED: {e}")
            all_ok = False
    
    if all_ok:
        print("\n✓ All checks passed!")
    else:
        print("\n✗ Some checks failed. Please review the errors above.")
    
    print("=" * 60)
    
    return all_ok


if __name__ == "__main__":
    # Run setup
    success = setup_framework()
    
    if success:
        # Verify setup
        verify_setup()
