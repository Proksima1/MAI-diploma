from dataclasses import FrozenInstanceError
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from pyiceberg.manifest import DataFileContent, ManifestEntryStatus

PINNED_ID = 400
CURRENT_ID = 900

ADDED = 1
EXISTING = 0
DELETED = 2
DATA = 0
POSITION = 1
EQUALITY = 2


def _manifest(*entries: tuple[int, int]) -> Mock:
    def fetch_manifest_entry(file_io: object, *, discard_deleted: bool = True):
        return [
            SimpleNamespace(status=status, data_file=SimpleNamespace(content=content))
            for status, content in entries
            if status != DELETED or not discard_deleted
        ]

    return Mock(
        spec=["fetch_manifest_entry"],
        fetch_manifest_entry=Mock(side_effect=fetch_manifest_entry),
    )


def _table(*manifests: Mock, format_version: int = 2) -> tuple[Mock, Mock]:
    pinned = Mock(spec=["manifests"], manifests=Mock(return_value=list(manifests)))
    current = Mock(spec=["manifests"], manifests=Mock(return_value=[]))
    table = Mock(
        spec=["metadata", "io", "snapshot_by_id", "current_snapshot", "scan"],
        metadata=SimpleNamespace(format_version=format_version),
        io=Mock(spec=["new_input", "new_output"]),
        snapshot_by_id=Mock(side_effect={PINNED_ID: pinned, CURRENT_ID: current}.get),
        current_snapshot=Mock(return_value=current),
    )
    return table, pinned


@pytest.mark.parametrize(
    ("entries", "format_version", "allowed", "reason", "delete_kinds"),
    [
        ((), 1, True, "no_delete_files", ()),
        (((ADDED, DATA), (DELETED, POSITION)), 2, True, "no_delete_files", ()),
        (((ADDED, POSITION),), 2, False, "delete_files_present", ("position",)),
        (((EXISTING, EQUALITY),), 2, False, "delete_files_present", ("equality",)),
        (
            ((ADDED, POSITION), (EXISTING, EQUALITY), (ADDED, EQUALITY)),
            2,
            False,
            "delete_files_present",
            ("equality", "position"),
        ),
        (((ADDED, 99),), 2, False, "unsupported_format", ()),
        ((), 3, False, "unsupported_format", ()),
    ],
)
def test_check_direct_read_classifies_pinned_snapshot(
    entries, format_version, allowed, reason, delete_kinds
):
    from discovery.direct_read import DirectReadDecision, check_direct_read

    manifest = _manifest(*entries)
    table, _ = _table(manifest, format_version=format_version)

    decision = check_direct_read(table, PINNED_ID)

    assert decision == DirectReadDecision(PINNED_ID, allowed, reason, delete_kinds)
    table.current_snapshot.assert_not_called()
    table.scan.assert_not_called()
    table.io.new_input.assert_not_called()
    table.io.new_output.assert_not_called()
    if format_version in {1, 2}:
        table.snapshot_by_id.assert_called_once_with(PINNED_ID)
        manifest.fetch_manifest_entry.assert_called_once_with(
            table.io, discard_deleted=True
        )


@pytest.mark.parametrize("status", list(ManifestEntryStatus))
@pytest.mark.parametrize(
    ("content", "delete_kinds"),
    [
        (DataFileContent.DATA, ()),
        (DataFileContent.POSITION_DELETES, ("position",)),
        (DataFileContent.EQUALITY_DELETES, ("equality",)),
    ],
)
def test_check_direct_read_classifies_pyiceberg_enums(status, content, delete_kinds):
    from discovery.direct_read import DirectReadDecision, check_direct_read

    manifest = _manifest((status, content))
    table, _ = _table(manifest)
    expected_kinds = () if status == ManifestEntryStatus.DELETED else delete_kinds
    allowed = len(expected_kinds) == 0
    reason = "no_delete_files" if allowed else "delete_files_present"

    decision = check_direct_read(table, PINNED_ID)

    assert decision == DirectReadDecision(PINNED_ID, allowed, reason, expected_kinds)
    table.snapshot_by_id.assert_called_once_with(PINNED_ID)
    manifest.fetch_manifest_entry.assert_called_once_with(table.io, discard_deleted=True)
    table.current_snapshot.assert_not_called()
    table.scan.assert_not_called()
    table.io.new_input.assert_not_called()
    table.io.new_output.assert_not_called()


@pytest.mark.parametrize(
    ("status", "content"),
    [
        (99, DataFileContent.DATA),
        (99, DataFileContent.POSITION_DELETES),
        (ManifestEntryStatus.ADDED, 99),
        (ManifestEntryStatus.EXISTING, 99),
    ],
)
def test_check_direct_read_rejects_unknown_codes_with_pyiceberg_enums(status, content):
    from discovery.direct_read import DirectReadDecision, check_direct_read

    table, _ = _table(_manifest((status, content)))

    decision = check_direct_read(table, PINNED_ID)

    assert decision == DirectReadDecision(PINNED_ID, False, "unsupported_format", ())
    table.scan.assert_not_called()


@pytest.mark.parametrize("has_current_snapshot", [True, False])
def test_check_direct_read_rejects_unknown_snapshot_without_fallback(
    has_current_snapshot,
):
    from discovery.direct_read import DirectReadDecision, check_direct_read

    missing_id = 1234
    table, _ = _table(_manifest((ADDED, DATA)))
    if not has_current_snapshot:
        table.snapshot_by_id.side_effect = None
        table.snapshot_by_id.return_value = None
        table.current_snapshot.return_value = None

    decision = check_direct_read(table, missing_id)

    assert decision == DirectReadDecision(missing_id, False, "snapshot_unavailable", ())
    table.snapshot_by_id.assert_called_once_with(missing_id)
    table.current_snapshot.assert_not_called()
    table.scan.assert_not_called()


@pytest.mark.parametrize("failure_stage", ["manifest_list", "second_manifest"])
def test_check_direct_read_fails_closed_on_metadata_error(failure_stage):
    from discovery.direct_read import DirectReadDecision, check_direct_read

    first_manifest = _manifest((ADDED, DATA))
    unreadable_manifest = _manifest()
    table, pinned = _table(first_manifest, unreadable_manifest)
    if failure_stage == "manifest_list":
        pinned.manifests.side_effect = OSError("unreadable manifest list")
    else:
        unreadable_manifest.fetch_manifest_entry.side_effect = ValueError(
            "invalid Avro"
        )

    decision = check_direct_read(table, PINNED_ID)

    assert decision == DirectReadDecision(PINNED_ID, False, "metadata_unavailable", ())
    if failure_stage == "second_manifest":
        first_manifest.fetch_manifest_entry.assert_called_once()
        unreadable_manifest.fetch_manifest_entry.assert_called_once()


def test_direct_read_decision_is_immutable():
    from discovery.direct_read import DirectReadDecision

    decision: Any = DirectReadDecision(PINNED_ID, True, "no_delete_files", ())

    with pytest.raises(FrozenInstanceError):
        decision.allowed = False


def test_table_changes_is_disabled():
    from discovery.direct_read import TABLE_CHANGES_SUPPORTED

    assert TABLE_CHANGES_SUPPORTED is False
