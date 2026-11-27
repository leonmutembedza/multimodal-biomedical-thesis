import json

import pytest

from thesis_ingest.processing.manifest import merge_jsonl


def test_manifest_merge_keeps_completed_rows_and_replaces_record_version(tmp_path):
    path = tmp_path / "records.jsonl"
    merge_jsonl(path, [{"source_record_id": "record1", "value": "first"}])
    merge_jsonl(path, [])
    merge_jsonl(path, [
        {"source_record_id": "record1", "value": "updated"},
        {"source_record_id": "record2", "value": "new"},
    ])
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert rows == [
        {"source_record_id": "record1", "value": "updated"},
        {"source_record_id": "record2", "value": "new"},
    ]


def test_manifest_merge_rejects_corrupt_rows(tmp_path):
    path = tmp_path / "records.jsonl"
    path.write_text("not-json\n")
    with pytest.raises(json.JSONDecodeError):
        merge_jsonl(path, [])
