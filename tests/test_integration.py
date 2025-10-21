import os
import json
import pandas as pd
import pytest
import pyarrow as pa
import pyarrow.parquet as pq
from unittest.mock import MagicMock
from dags.tasks.ingest import Ingestion

@pytest.fixture
def tmp_data_dir(tmp_path):
    """
    Creates a temp directory with sample telemetry + config data.
    """
    base_path = tmp_path / "telemetry"
    base_path.mkdir()

    # --- telemetry data (2024-01-01 00:00) ---
    telemetry_dir = base_path / "2024-01-01" / "00"
    telemetry_dir.mkdir(parents=True)
    df = pd.DataFrame({
        "device_id": [1, 2],
        "timestamp": ["2024-01-01 00:05:00", "2024-01-01 00:10:00"],
        "reading": [100, 200]
    })
    pq.write_table(pa.Table.from_pandas(df), telemetry_dir / "telemetry.parquet")

    # --- config data ---
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "device.json").write_text(json.dumps({"device_id": 1, "type": "sensor"}))
    df.to_csv(config_dir / "device.csv", index=False)
    df.to_parquet(config_dir / "device.parquet")
    (config_dir / "ignore.txt").write_text("skip me")

    return base_path, config_dir


def test_ingestion_end_to_end(tmp_data_dir, caplog):
    base_path, config_dir = tmp_data_dir
    ingestion = Ingestion()

    # --- 1. Telemetry ingestion ---
    rows = ingestion.ingest_telemetry(str(base_path), execution_date=pd.Timestamp("2024-01-01"))
    assert rows == 2  # 2 rows ingested
    assert "Ingested 2 rows" in caplog.text

    # --- 2. Config ingestion ---
    config_rows = ingestion.ingest_config(str(config_dir))
    assert config_rows >= 1  # JSON/CSV/Parquet all ingested
    assert "Skipping unsupported file type" in caplog.text

    # --- 3. Metadata logging ---
    metadata = ingestion.log_ingestion_metadata()
    assert "telemetry_rows" in metadata
    assert metadata["telemetry_rows"] == 2
    assert metadata["config_rows"] >= 1

    # --- 4. Checkpointing with mocked TaskInstance ---
    ti = MagicMock()
    ingestion.checkpointing(ti, last_run_time="2024-01-01T00:00:00")
    ti.xcom_push.assert_called_once()

    ti.xcom_pull.return_value = "2024-01-01T00:00:00"
    ts = ingestion.checkpointing(ti)
    assert ts == "2024-01-01T00:00:00"
