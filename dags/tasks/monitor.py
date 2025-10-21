# tasks/utils/reporting.py
import os
import csv
import time
from datetime import datetime
from tasks.config.settings import REPORTS_DIR, REPORTS_FILE_NAME

class PipelineReporter:
    def __init__(self):
        # Ensure the reports directory exists
        os.makedirs(REPORTS_DIR, exist_ok=True)

        # Pick report name from settings
        self.report_path = os.path.join(REPORTS_DIR, REPORTS_FILE_NAME)
        self.start_times = {}
        self.metrics = {
            "dag_run_time": datetime.utcnow().isoformat(),
            "records_processed": 0,
            "anomalies_detected": 0,
            "iceberg_file_count": 0,
            "partitions_updated": 0,
            "task_durations": {}
        }

    def start_task(self, task_name: str):
        self.start_times[task_name] = time.time()

    def end_task(self, task_name: str):
        duration = round(time.time() - self.start_times.get(task_name, time.time()), 2)
        self.metrics["task_durations"][task_name] = duration

    def set_metric(self, key: str, value):
        self.metrics[key] = value

    def export_csv(self):
        header = [
            "dag_run_time",
            "records_processed",
            "anomalies_detected",
            "iceberg_file_count",
            "partitions_updated",
            "transform_time",
            "validate_time",
            "store_time"
        ]

        row = {
            "dag_run_time": self.metrics["dag_run_time"],
            "records_processed": self.metrics["records_processed"],
            "anomalies_detected": self.metrics["anomalies_detected"],
            "iceberg_file_count": self.metrics["iceberg_file_count"],
            "partitions_updated": self.metrics["partitions_updated"],
            "transform_time": self.metrics["task_durations"].get("transform", 0),
            "validate_time": self.metrics["task_durations"].get("validate", 0),
            "store_time": self.metrics["task_durations"].get("store", 0),
        }

        file_exists = os.path.isfile(self.report_path)
        with open(self.report_path, "a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=header)
            if not file_exists:
                writer.writeheader()
            writer.writerow(row)

        print(f"Report updated at: {self.report_path}")
