from airflow import DAG
from airflow.decorators import task
from datetime import timedelta
from tasks.ingest import Ingestion
from tasks.transform import Transformation
from tasks.validate import Validation
from dags.tasks.load import IcebergStorage
#from dags.tasks.monitor import Reports

from airflow import DAG
from airflow.decorators import task
from datetime import timedelta
from tasks.config.settings import DEVICE_DAG_CONFIG, default_args, max_active_runs, catchup

# -----------------------
# DAG Definition
# -----------------------
with DAG(
    dag_id="device_config_pipeline",
    default_args=default_args,
    description="Device Config ETL pipeline with Iceberg storage and reporting",
    schedule_interval=DEVICE_DAG_CONFIG.get("schedule_interval", "@weekly"),
    catchup=catchup,
    max_active_runs=max_active_runs,
    tags=["DeviceConfig"],
) as dag:

    # -----------------------
    # Ingest Device Config
    # -----------------------
    @task(retries=3, retry_delay=timedelta(minutes=5))
    def ingest_config_data(ti=None):
        from tasks.ingest import Ingestion

        ingestion = Ingestion()
        config_rows = ingestion.ingest_config(DEVICE_DAG_CONFIG["config_path"])
        ingestion.log_ingestion_metadata()

        # Push metrics
        ti.xcom_push(key="config_rows_ingested", value=config_rows)
        return config_rows

    # -----------------------
    # Validate Device Config
    # -----------------------
    @task(retries=2, retry_delay=timedelta(minutes=2))
    def validate_config_data(ti=None):
        from tasks.ingest import Ingestion
        from tasks.validate import Validation

        ingestion = Ingestion()
        config_df = ingestion.con.execute("SELECT * FROM config_snapshot").fetchdf()
        validator = Validation()
        anomalies = validator.validate_and_log(config_df)

        # Push metrics
        ti.xcom_push(key="config_anomalies", value=anomalies)
        return config_df

    # -----------------------
    # Transform Device Config
    # -----------------------
    @task(retries=2, retry_delay=timedelta(minutes=2))
    def transform_config_data(config_df):

        from tasks.transform import Transformation

        transformer = Transformation()
        transformed_df = transformer.transform_device_config_data(config_df)
        return transformed_df

    # -----------------------
    # Load Processed Config to Iceberg
    # -----------------------
    @task(retries=2, retry_delay=timedelta(minutes=2))
    def load_config_data(transformed_df, ti=None):
        from tasks.load import IcebergStorage

        storage = IcebergStorage()
        storage.store_processed_data(transformed_df)

        # Push Iceberg metrics
        ti.xcom_push(
            key="iceberg_stats",
            value={"file_count": storage.last_file_count, "partitions_updated": storage.last_partitions_updated}
        )
        return True

    # -----------------------
    # Generate Device Config Reports
    # -----------------------
    @task(retries=1)
    def generate_config_reports(ti=None):
        from tasks.monitor import PipelineReporter

        reporter = PipelineReporter()

        rows = ti.xcom_pull(task_ids="ingest_config_data", key="config_rows_ingested") or 0
        anomalies = ti.xcom_pull(task_ids="validate_config_data", key="config_anomalies") or 0
        iceberg_stats = ti.xcom_pull(task_ids="load_config_data", key="iceberg_stats") or {}

        reporter.set_metric("records_processed", rows)
        reporter.set_metric("anomalies_detected", anomalies)
        reporter.set_metric("iceberg_file_count", iceberg_stats.get("file_count", 0))
        reporter.set_metric("partitions_updated", iceberg_stats.get("partitions_updated", 0))

        reporter.export_csv()
        return True

    # -----------------------
    # DAG Task Dependencies
    # -----------------------
    ingested = ingest_config_data()
    validated = validate_config_data()
    transformed = transform_config_data(validated)
    loaded = load_config_data(transformed)
    reported = generate_config_reports()

    ingested >> validated >> transformed >> loaded >> reported
