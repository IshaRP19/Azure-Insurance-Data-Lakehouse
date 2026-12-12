from pathlib import Path

import pytest

from lakehouse.bronze import add_ingestion_metadata, read_files_batch

SAMPLE = Path(__file__).resolve().parent.parent / "data" / "sample"


def test_batch_reader_keeps_everything_as_string(spark):
    df = read_files_batch(spark, "csv", str(SAMPLE / "policy_admin" / "policies_*.csv"))
    assert {t for _, t in df.dtypes} == {"string"}
    j = read_files_batch(spark, "json", str(SAMPLE / "claims" / "claims_*.json"))
    assert {t for _, t in j.dtypes} == {"string"}


def test_ingestion_metadata_records_file_system_and_time(spark):
    df = add_ingestion_metadata(read_files_batch(spark, "csv", str(SAMPLE / "policy_admin" / "policies_*.csv")), "policy_admin")
    files = {r["_source_file"].rsplit("/", 1)[-1] for r in df.select("_source_file").distinct().collect()}
    assert files == {"policies_20260101.csv", "policies_20260102.csv"}
    assert df.select("_source_system").distinct().collect()[0][0] == "policy_admin"
    assert df.filter("_ingest_ts IS NULL").count() == 0


def test_unsupported_format_is_rejected(spark):
    with pytest.raises(ValueError):
        read_files_batch(spark, "xml", "x")
