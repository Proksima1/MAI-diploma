"""Live M07 tables, M08 pins, M21 profiles and M22 domain snapshots."""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from test_m21 import SOURCE, Pin, ProfilingRun, _catalog, _claim, _metadata, _pin

from discovery.db.domains import DomainRegistryRepository
from discovery.domain_registry import DomainConfig, NamespaceKey, NamespaceMapping
from discovery.fixtures import fixture_names, write_fixtures
from discovery.iceberg import IcebergMetadataAdapter

SEED = 7


@dataclass(frozen=True)
class DiscoveryTables:
    manifest_path: Path
    catalog: Any
    adapter: IcebergMetadataAdapter
    identifiers: dict[str, tuple[str, str]]
    tables: dict[str, Any]
    pins: dict[str, Pin]
    manifest: dict[str, Any]

    @property
    def namespaces(self) -> dict[str, NamespaceKey]:
        return {
            role: NamespaceKey(catalog_id=SOURCE, namespace=identifier[:-1])
            for role, identifier in self.identifiers.items()
        }

    def field_id(self, role: str, column: str) -> int:
        return int(self.tables[role].schema().find_field(column).field_id)


@pytest.fixture
def discovery_tables(
    host_rest_catalog: Any, evidence: Any
) -> Iterator[DiscoveryTables]:
    prefix = f"block3_{uuid4().hex}"
    catalog = _catalog(host_rest_catalog)
    names = fixture_names(prefix)
    try:
        manifest_path = write_fixtures(prefix, seed=SEED)
        manifest = json.loads(manifest_path.read_bytes())
        identifiers = {
            role: (namespace, table) for role, (_, namespace, table) in names.items()
        }
        adapter = IcebergMetadataAdapter(catalog, catalog_id=SOURCE)
        pins = {
            role: _pin(adapter, identifier) for role, identifier in identifiers.items()
        }
        tables = {
            role: catalog.load_table(identifier)
            for role, identifier in identifiers.items()
        }
        evidence.record(
            seed=SEED,
            fixture_identities=[
                pin.identity.model_dump(mode="json") for pin in pins.values()
            ],
            snapshot_ids=[pin.version.snapshot_id for pin in pins.values()],
            fixture_manifest=manifest,
        )
        for role, pin in pins.items():
            entry = manifest["tables"][role]
            evidence.check(
                f"M08 resolves the M07 pin for {role}",
                (entry["table_uuid"], entry["metadata_location"], entry["snapshot_id"]),
                (
                    str(pin.identity.table_uuid),
                    pin.version.metadata_location,
                    pin.version.snapshot_id,
                ),
            )
        yield DiscoveryTables(
            manifest_path, catalog, adapter, identifiers, tables, pins, manifest
        )
    finally:
        existing = set(catalog.list_namespaces())
        for _, namespace, _ in names.values():
            if (namespace,) in existing:
                for identifier in catalog.list_tables((namespace,)):
                    catalog.drop_table(identifier)
                catalog.drop_namespace((namespace,))


@pytest.fixture
def discovery_profiles(
    discovery_tables: DiscoveryTables, run: ProfilingRun
) -> ProfilingRun:
    for role, pin in discovery_tables.pins.items():
        paths, _ = _metadata(discovery_tables.tables[role], pin)
        lease = _claim(run.engine, pin)
        result = run.collect(lease, paths)
        run.evidence.check(
            f"M21 preserves the physical M07 snapshot for {role}",
            (
                pin.identity,
                pin.version,
                "complete",
                discovery_tables.manifest["tables"][role]["row_count"],
            ),
            (
                result.table_identity,
                result.table_version,
                result.status,
                result.physical_row_count,
            ),
        )
        run.check_io(lease, set(paths))
    return run


def publish_domains(
    repository: DomainRegistryRepository,
    namespaces: dict[str, NamespaceKey],
    *,
    revision: int,
    out_of_scope: frozenset[str] = frozenset(),
    unmapped: frozenset[str] = frozenset(),
    domain_by_role: dict[str, str] | None = None,
) -> int:
    domains = (
        domain_by_role
        if domain_by_role is not None
        else {role: role for role in namespaces}
    )
    return repository.publish(
        DomainConfig(
            domains=sorted(set(domains.values())),
            mappings=[
                NamespaceMapping(
                    catalog_id=key.catalog_id,
                    namespace=key.namespace,
                    domain_id=domains[role],
                )
                for role, key in namespaces.items()
                if role not in unmapped
            ],
            scope=[key for role, key in namespaces.items() if role not in out_of_scope],
        ),
        expected_revision=revision,
    ).revision
