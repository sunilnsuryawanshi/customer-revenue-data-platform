import pandas as pd

from ingestion.contracts import SourceAdapter, SourceBatch, SourceMetadata


def test_source_metadata_identifies_source():
    metadata = SourceMetadata(
        source_type="postgresql",
        source_name="operational_db",
        source_object="public.customers",
    )

    assert metadata.source_type == "postgresql"
    assert metadata.source_name == "operational_db"
    assert metadata.source_object == "public.customers"


def test_source_batch_preserves_existing_contract():
    batch = SourceBatch(
        data=pd.DataFrame({"customer_id": ["C001"]}),
        records=[{"customer_id": "C001"}],
        source_row_numbers=[1],
        source_locations=[{"record_position": 1}],
    )

    assert batch.row_count == 1
    assert batch.source_row_numbers == [1]


def test_file_adapter_can_implement_common_protocol():
    class ExampleAdapter:
        metadata = SourceMetadata(
            source_type="example",
            source_name="example_source",
            source_object="example_object",
        )

        def iter_batches(self):
            yield SourceBatch(
                data=pd.DataFrame({"id": [1]}),
                records=[{"id": 1}],
                source_row_numbers=[1],
                source_locations=[{"record_position": 1}],
            )

    adapter: SourceAdapter = ExampleAdapter()

    assert adapter.metadata.source_type == "example"
    assert adapter.metadata.source_name == "example_source"
    assert next(adapter.iter_batches()).row_count == 1