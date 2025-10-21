import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date
from tasks.config.settings import ICEBERG_CONFIG

class IcebergStorage:
    """
    Spark-based Iceberg data loader.
    Handles:
        - Table creation (partitioned by event_date, device_type)
        - Schema evolution (auto-add new columns)
        - Upserts using MERGE INTO
        - Table optimization and snapshot cleanup
    """

    def __init__(self):
        # -------------------------
        # Config parameters
        # -------------------------
        self.warehouse_path = ICEBERG_CONFIG["warehouse_path"]
        self.table_name = ICEBERG_CONFIG["table_name"]
        self.partition_cols = ICEBERG_CONFIG["partition_cols"]
        self.upsert_keys = ICEBERG_CONFIG["upsert_keys"]

        # -------------------------
        # Spark session initialization
        # -------------------------
        self.spark = (
            SparkSession.builder
            .appName("TelemetryIcebergIngestion")
            .master("spark://spark-master:7077")
            .config("spark.sql.catalog.my_catalog", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.my_catalog.type", "hadoop")
            .config("spark.sql.catalog.my_catalog.warehouse", self.warehouse_path)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.iceberg.handle-timestamp-without-timezone", "true")
            .getOrCreate()
        )

        self.full_table_path = f"my_catalog.{self.table_name}"

    # ------------------------------------------------------------------
    # Create Table if Not Exists
    # ------------------------------------------------------------------
    def create_table_if_not_exists(self, df):
        """
        Creates Iceberg table with partitioning if it does not exist.
        """
        print(f"Checking if Iceberg table {self.full_table_path} exists...")
        try:
            self.spark.sql(f"DESCRIBE TABLE {self.full_table_path}")
            print(f"Table {self.full_table_path} already exists.")
        except Exception:
            print(f"Creating new Iceberg table: {self.full_table_path}")
            sdf = self.spark.createDataFrame(df)

            # Derive event_date if timestamp column exists
            if "timestamp" in sdf.columns:
                sdf = sdf.withColumn("event_date", to_date(col("timestamp")))

            (
                sdf.writeTo(self.full_table_path)
                .using("iceberg")
                .tableProperty("format-version", "2")
                .tableProperty("write.format.default", "parquet")
                .partitionedBy(*self.partition_cols)
                .create()
            )
            print(f"Table {self.full_table_path} created successfully.")

    # ------------------------------------------------------------------
    # Schema Evolution (auto add new columns)
    # ------------------------------------------------------------------
    def evolve_schema(self, df):
        """
        Detect and add new columns to Iceberg table dynamically.
        """
        print("Checking for schema evolution...")
        try:
            existing_cols = [f.name for f in self.spark.table(self.full_table_path).schema]
            sdf = self.spark.createDataFrame(df)
            new_cols = [f for f in sdf.schema.fields if f.name not in existing_cols]

            if not new_cols:
                print("No new columns to add.")
                return

            print(f"Adding new columns: {[f.name for f in new_cols]}")
            alter_stmt = (
                f"ALTER TABLE {self.full_table_path} ADD COLUMNS ("
                + ", ".join([f"{f.name} {f.dataType.simpleString()}" for f in new_cols])
                + ")"
            )
            self.spark.sql(alter_stmt)
            print("Schema evolution completed.")
        except Exception as e:
            print(f"Schema evolution failed: {e}")

    # ------------------------------------------------------------------
    # Upsert (Merge) Logic
    # ------------------------------------------------------------------
    def upsert_data(self, df):
        """
        Merge new or updated rows using MERGE INTO.
        """
        print("Performing upsert...")
        sdf = self.spark.createDataFrame(df)

        # Add event_date if timestamp exists
        if "timestamp" in sdf.columns:
            sdf = sdf.withColumn("event_date", to_date(col("timestamp")))

        sdf.createOrReplaceTempView("staging_view")

        # Create ON condition for merge
        key_conditions = " AND ".join(
            [f"target.{k} = source.{k}" for k in self.upsert_keys]
        )

        merge_query = f"""
        MERGE INTO {self.full_table_path} AS target
        USING staging_view AS source
        ON {key_conditions}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """

        try:
            self.spark.sql(merge_query)
            print(f"Upsert successful for {len(df)} rows.")
        except Exception as e:
            print(f"Upsert failed: {e}")

    # ------------------------------------------------------------------
    # Optimization & Maintenance
    # ------------------------------------------------------------------
    def optimize_table(self):
        """
        Compact small files and clean old snapshots.
        """
        print(f"Optimizing Iceberg table {self.full_table_path}...")
        try:
            # Combine small files into larger ones
            self.spark.sql(
                f"CALL my_catalog.system.rewrite_data_files(table => '{self.full_table_path}')"
            )
            # Expire old snapshots (7 days)
            self.spark.sql(
                f"CALL my_catalog.system.expire_snapshots(table => '{self.full_table_path}', older_than => TIMESTAMPADD('DAY', -7, CURRENT_TIMESTAMP))"
            )
            print("Optimization complete.")
        except Exception as e:
            print(f"Optimization failed: {e}")

    # ------------------------------------------------------------------
    # Airflow Entry Point
    # ------------------------------------------------------------------
    def store_processed_data(self, df):
        """
        Called from DAG. Orchestrates table creation, schema evolution, upserts, and optimization.
        """
        if df.empty:
            print("Received empty DataFrame. Skipping write.")
            return {"files": 0, "partitions": 0}

        print(f"Storing processed telemetry data into Iceberg table: {self.table_name}")

        start_time = time.time()
        self.create_table_if_not_exists(df)
        self.evolve_schema(df)
        self.upsert_data(df)
        self.optimize_table()

        # Fetch commit stats
        result = self.spark.sql(f"SELECT * FROM my_catalog.system.snapshots WHERE table='my_catalog.{self.table_name}' ORDER BY committed_at DESC LIMIT 1").collect()
        files = result[0].operationMetrics.get("num_data_files", 0) if result else 0
        partitions = result[0].operationMetrics.get("num_partitions", 0) if result else 0

        print(f"Stored data into {self.table_name} in {round(time.time() - start_time, 2)}s")
        return {"files": files, "partitions": partitions}