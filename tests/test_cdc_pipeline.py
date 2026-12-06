import json
import sys
import os
import pytest
from pyspark.sql import SparkSession

# Agregamos src al path para importar directamente nuestras funciones de producción
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

from importlib import import_module
cdc_module = import_module("02_cdc_upsert_pipeline")


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("CDC_DataQuality_Tests")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_cdc_upsert_merges_and_deduplicates(spark, tmp_path):
    """Verifica que el Upsert actualice registros existentes y agregue los nuevos sin duplicar."""
    day1_file = tmp_path / "day1.json"
    day2_file = tmp_path / "day2.json"
    master_dir = str(tmp_path / "orders_master")

    day1_data = [
        {"order_id": "ORD-1", "customer_id": "C1", "amount": 100.0, "status": "PENDING", "updated_at": "2026-12-01 10:00:00"},
        {"order_id": "ORD-2", "customer_id": "C2", "amount": 50.0, "status": "PAID", "updated_at": "2026-12-01 11:00:00"},
    ]
    day2_data = [
        {"order_id": "ORD-1", "customer_id": "C1", "amount": 100.0, "status": "SHIPPED", "updated_at": "2026-12-02 09:00:00"},
        {"order_id": "ORD-3", "customer_id": "C3", "amount": 75.0, "status": "PAID", "updated_at": "2026-12-02 10:00:00"},
    ]

    day1_file.write_text("\n".join(json.dumps(r) for r in day1_data), encoding="utf-8")
    day2_file.write_text("\n".join(json.dumps(r) for r in day2_data), encoding="utf-8")

    cdc_module.run_cdc_upsert(spark, str(day1_file), master_dir)
    cdc_module.run_cdc_upsert(spark, str(day2_file), master_dir)

    df_master = spark.read.parquet(master_dir)
    assert df_master.count() == 3

    ord1_status = df_master.filter("order_id = 'ORD-1'").collect()[0]["status"]
    assert ord1_status == "SHIPPED"


def test_data_quality_gate_blocks_corrupt_records(spark, tmp_path):
    """Verifica que el pipeline aborte con ValueError si llegan montos <= 0 o estatus inválidos."""
    corrupt_file = tmp_path / "corrupt.json"
    master_dir = str(tmp_path / "orders_master_dq")

    corrupt_data = [
        {"order_id": "ORD-99", "customer_id": "C9", "amount": -25.0, "status": "INVALID_STATUS", "updated_at": "2026-12-01 10:00:00"}
    ]
    corrupt_file.write_text("\n".join(json.dumps(r) for r in corrupt_data), encoding="utf-8")

    with pytest.raises(ValueError, match="DATA QUALITY FAILURE"):
        cdc_module.run_cdc_upsert(spark, str(corrupt_file), master_dir)