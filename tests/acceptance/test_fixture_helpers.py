import gzip
from io import BytesIO

import pytest


@pytest.mark.parametrize("compressed", [False, True])
def test_metadata_oracle_reads_plain_and_gzip_json(read_metadata_json, compressed):
    content = b'{"format-version":2,"snapshots":[],"table-uuid":"independent"}'
    stream = BytesIO(gzip.compress(content) if compressed else content)

    metadata = read_metadata_json(stream)

    assert metadata == {
        "format-version": 2,
        "snapshots": [],
        "table-uuid": "independent",
    }


def test_metadata_oracle_rejects_truncated_gzip(read_metadata_json):
    stream = BytesIO(gzip.compress(b"{}")[:-5])

    with pytest.raises(EOFError):
        read_metadata_json(stream)
