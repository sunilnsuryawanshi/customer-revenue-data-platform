from pathlib import Path

import pytest

from ingestion.adapters import FileSourceAdapter
from ingestion.contracts import SourceAdapter, SourceBatch, SourceMetadata


def test_file_adapter_implements_common_interface(tmp_path: Path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender\nC001,Male\nC002,Female\n",
        encoding="utf-8",
    )

    source_config = {
        "name": "telco_customer",
        "supported_formats": ["csv"],
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "columns": [
            {"name": "customerID"},
            {"name": "gender"},
        ]
    }

    adapter: SourceAdapter = FileSourceAdapter(
        file_path=file_path,
        source_config=source_config,
        schema=schema,
        batch_size=1,
    )

    batches = list(adapter.iter_batches())

    assert len(batches) == 2
    assert all(isinstance(batch, SourceBatch) for batch in batches)
    assert batches[0].records[0]["customerID"] == "C001"
    assert batches[1].records[0]["customerID"] == "C002"


def test_file_adapter_exposes_source_metadata(tmp_path: Path):
    adapter = FileSourceAdapter(
        file_path=tmp_path / "customers.csv",
        source_config={"name": "telco_customer"},
        schema={},
        batch_size=100,
    )

    assert adapter.metadata == SourceMetadata(
        source_type="file",
        source_name="telco_customer",
        source_object=str(tmp_path / "customers.csv"),
    )


def test_file_adapter_rejects_invalid_batch_size(tmp_path: Path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender\nC001,Male\n",
        encoding="utf-8",
    )

    adapter = FileSourceAdapter(
        file_path=file_path,
        source_config={"supported_formats": ["csv"]},
        schema={},
        batch_size=0,
    )

    with pytest.raises(ValueError, match="batch_size must be positive"):
        list(adapter.iter_batches())