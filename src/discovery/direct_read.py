"""Check whether a pinned Iceberg snapshot permits direct Parquet reads."""

from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyiceberg.table import Table


TABLE_CHANGES_SUPPORTED = False


# Iceberg v1/v2 manifest entries serialize these status and content codes as integers.
class _ManifestEntryStatus(IntEnum):
    EXISTING = 0
    ADDED = 1
    DELETED = 2


class _DataFileContent(IntEnum):
    DATA = 0
    POSITION_DELETES = 1
    EQUALITY_DELETES = 2


_DELETE_KINDS: dict[int, str] = {
    _DataFileContent.POSITION_DELETES: "position",
    _DataFileContent.EQUALITY_DELETES: "equality",
}


@dataclass(frozen=True)
class DirectReadDecision:
    snapshot_id: int
    allowed: bool
    reason: str
    delete_kinds: tuple[str, ...]


def check_direct_read(table: "Table", snapshot_id: int) -> DirectReadDecision:
    """Inspect every manifest of the selected snapshot, failing closed on metadata errors."""
    delete_kinds: set[str] = set()
    unsupported_format = False

    try:
        snapshot = table.snapshot_by_id(snapshot_id)
        if snapshot is None:
            return DirectReadDecision(snapshot_id, False, "snapshot_unavailable", ())
        if table.metadata.format_version not in (1, 2):
            return DirectReadDecision(snapshot_id, False, "unsupported_format", ())

        file_io = table.io
        for manifest in snapshot.manifests(file_io):
            for entry in manifest.fetch_manifest_entry(file_io, discard_deleted=True):
                if entry.status == _ManifestEntryStatus.DELETED:
                    continue
                content = entry.data_file.content
                if entry.status not in (
                    _ManifestEntryStatus.ADDED,
                    _ManifestEntryStatus.EXISTING,
                ) or (
                    content != _DataFileContent.DATA and content not in _DELETE_KINDS
                ):
                    unsupported_format = True
                elif content in _DELETE_KINDS:
                    delete_kinds.add(_DELETE_KINDS[content])
    # FileIO backends and Avro decoders can raise different exceptions. Fail closed for all.
    except Exception:  # noqa: BLE001
        return DirectReadDecision(snapshot_id, False, "metadata_unavailable", ())

    if unsupported_format:
        return DirectReadDecision(snapshot_id, False, "unsupported_format", ())
    if delete_kinds:
        return DirectReadDecision(
            snapshot_id, False, "delete_files_present", tuple(sorted(delete_kinds))
        )
    return DirectReadDecision(snapshot_id, True, "no_delete_files", ())
