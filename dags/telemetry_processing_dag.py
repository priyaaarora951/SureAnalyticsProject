from airflow import DAG
from airflow.decorators import task
from datetime import timedelta
import datetime

from tasks.config.settings import (
    TELEMETRY_DAG_CONFIG,
    DEVICE_DAG_CONFIG,
    default_args,
    max_active_runs,
    catchup,
)

# -----------------------
# DAG Definition
# -----------------------
with DAG(
    dag_id="core_telemetry_pipeline",
    default_args=default_args,
    description="Telemetry ETL pipeline with DuckDB snapshot, validation, anomaly detection, Iceberg storage, and monitoring",
    schedule_interval=TELEMETRY_DAG_CONFIG["schedule_interval"],  # hourly
    catchup=catchup,
    max_active_runs=max_active_runs,
    tags=["Telemetry"],
) as dag:

    # -----------------------
    # Ingest Telemetry & Config
    # -----------------------
    @task(retries=3, retry_delay=timedelta(minutes=5))
    def ingest_telemetry(ti=None, execution_date=None):
        from tasks.ingest import Ingestion

        ingestion = Ingestion()
        last_run_time = ingestion.checkpointing(ti)

        ingestion.ingest_telemetry(
            TELEMETRY_DAG_CONFIG["parquet_path"],
            execution_date=execution_date,
            checkpoint_ts=last_run_time,
        )
        ingestion.ingest_config(DEVICE_DAG_CONFIG["config_path"])
        ingestion.log_ingestion_metadata()

        now_str = datetime.datetime.now().isoformat()
        ingestion.checkpointing(ti, last_run_time=now_str)

        # Push metric
        ti.xcom_push(key="records_processed", value=ingestion.last_record_count)
        return True

    # -----------------------
    # Validate Telemetry Snapshot
    # -----------------------
    @task(retries=2, retry_delay=timedelta(minutes=2))
    def validate_telemetry(ti=None):
        from tasks.ingest import Ingestion
        from tasks.validate import Validation

        ingestion = Ingestion()
        df_snapshot = ingestion.con.execute("SELECT * FROM telemetry_snapshot").fetchdf()

        validator = Validation()
        anomalies = validator.validate_and_log(df_snapshot)

        # Push anomalies count
        ti.xcom_push(key="anomalies_detected", value=anomalies)
        return True

    # -----------------------
    # Transform + Validate + Load Batches
    # -----------------------
    @task(retries=2, retry_delay=timedelta(minutes=2))
    def transform_and_store_batches(ti=None):
        from tasks.transform import Transformation
        from tasks.validate import Validation
        from tasks.load import IcebergStorage

        transformer = Transformation()
        validator = Validation()
        storage = IcebergStorage()

        total_files, total_partitions = 0, 0
        for batch_df in transformer.transform_telemetry_snapshot(
            config_df=transformer.con.execute("SELECT * FROM config_snapshot").fetchdf()
        ):
            if batch_df.empty:
                continue

            cleaned_batch = validator.validate_and_clean_data(batch_df)
            storage.store_processed_data(cleaned_batch)

            # Collect stats
            total_files += storage.last_file_count
            total_partitions += storage.last_partitions_updated

        # Push Iceberg stats
        ti.xcom_push(
            key="iceberg_stats",
            value={"file_count": total_files, "partitions_updated": total_partitions},
        )
        return True

    # -----------------------
    # Generate Telemetry Reports
    # -----------------------
    @task(retries=1)
    def generate_reports(ti=None):
        from tasks.monitor import PipelineReporter

        reporter = PipelineReporter()

        records = ti.xcom_pull(task_ids="ingest_telemetry", key="records_processed") or 0
        anomalies = ti.xcom_pull(task_ids="validate_telemetry", key="anomalies_detected") or 0
        iceberg_stats = ti.xcom_pull(task_ids="transform_and_store_batches", key="iceberg_stats") or {}

        reporter.set_metric("records_processed", records)
        reporter.set_metric("anomalies_detected", anomalies)
        reporter.set_metric("iceberg_file_count", iceberg_stats.get("file_count", 0))
        reporter.set_metric("partitions_updated", iceberg_stats.get("partitions_updated", 0))

        # Task durations can also be tracked if needed
        reporter.export_csv()
        return True

    # -----------------------
    # Task Dependencies
    # -----------------------
    ingested = ingest_telemetry()
    validated = validate_telemetry()
    processed = transform_and_store_batches()
    reported = generate_reports()

    ingested >> validated >> processed >> reported