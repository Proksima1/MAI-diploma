"""Live M07 acceptance against the bootstrapped M04–M06 stand."""

import json
import os
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import pytest

CATALOG = "lakehouse"
WAREHOUSE = "discovery"
CATALOG_URL = "http://localhost:8181/catalog"
TABLES = {
    "customers": ("crm", "customers", ("customer_id", "customer_name")),
    "orders": ("sales", "orders", ("order_id", "customer_id")),
    "customer_events": ("events", "customer_events", ("event_id", "customer_id")),
}
RELATIONS = {
    ("orders", "customer_id", "customers", "customer_id"): True,
    ("customer_events", "customer_id", "customers", "customer_id"): False,
}


def _rows(seed):
    base = seed * 1000
    return {
        "customers": [[base + 1, "Ada"], [base + 2, "Boris"], [base + 3, "Chen"]],
        "orders": [[1, base + 1], [2, base + 2], [3, base + 2], [4, base + 3]],
        "customer_events": [[1, base + 101], [2, base + 102], [3, base + 103]],
    }


class FixtureStand:
    def __init__(self, *, reader, writer, catalog, path, evidence):
        self.reader = reader
        self.writer = writer
        self.catalog = catalog
        self.path = path
        self.artifact_root = path / "cli-artifacts"
        self.fixtures_dir = self.artifact_root / "fixtures"
        self.evidence = evidence
        self.query_ids = []
        self.owned_tables = {}
        self.owned_namespaces = set()

    def query(self, cursor, sql):
        rows = cursor.execute(sql).fetchall()
        query_id = cursor.stats["queryId"]
        assert query_id
        self.query_ids.append(query_id)
        return rows

    def metadata(self, namespace, table):
        return self.catalog.load_table((namespace, table))

    def track_table(self, namespace, table, table_uuid):
        self.owned_tables[(namespace, table)] = table_uuid

    def drop_owned_table(self, namespace, table):
        if (namespace, table) not in self.catalog.list_tables(namespace):
            return
        expected = self.owned_tables[(namespace, table)]
        assert str(self.metadata(namespace, table).metadata.table_uuid) == expected
        self.query(self.writer, f"DROP TABLE {CATALOG}.{namespace}.{table}")

    def cleanup(self):
        for namespace, table in self.owned_tables:
            self.drop_owned_table(namespace, table)
        for namespace in sorted(self.owned_namespaces):
            self.query(self.writer, f"DROP SCHEMA {CATALOG}.{namespace} RESTRICT")

    def cli(self, prefix, seed, *, reset=False, succeeds=True):
        args = ["fixtures", "--prefix", prefix, "--seed", str(seed)]
        if reset:
            args.append("--reset")
        env = os.environ.copy()
        env.pop("DISCOVERY_DATABASE_URL", None)
        env["DISCOVERY_ARTIFACTS_DIR"] = str(self.artifact_root)
        run = subprocess.run(
            [sys.executable, "-m", "discovery", *args],
            cwd=self.path,
            env=env,
            text=True,
            capture_output=True,
            check=False,
            timeout=120,
        )
        self.evidence.check(
            f"{prefix} seed {seed} reset={reset} CLI success",
            succeeds,
            run.returncode == 0,
        )
        if not succeeds:
            self.evidence.record(
                **{f"{prefix}_seed_{seed}_reset_{reset}_diagnostic": run.stderr.strip()}
            )
            assert run.stderr.strip()
            assert "Traceback (most recent call last)" not in run.stderr
            return

        directory = self.fixtures_dir / prefix
        manifest_path = directory / "manifest.json"
        truth_path = directory / "ground_truth.json"
        manifest = json.loads(manifest_path.read_bytes())
        for role, (suffix, table, _) in TABLES.items():
            namespace = f"{prefix}_{suffix}"
            self.owned_namespaces.add(namespace)
            self.track_table(namespace, table, manifest["tables"][role]["table_uuid"])
        stdout = json.loads(run.stdout)
        paths = {
            self.path / Path(value)
            for value in stdout.values()
            if isinstance(value, str)
        }
        assert {manifest_path, truth_path} <= paths

    def files(self, prefix):
        directory = self.fixtures_dir / prefix
        return (
            (directory / "manifest.json").read_bytes(),
            (directory / "ground_truth.json").read_bytes(),
        )

    def inspect(self, prefix):
        observed = {}
        for role, (suffix, table, columns) in TABLES.items():
            namespace = f"{prefix}_{suffix}"
            name = f"{CATALOG}.{namespace}.{table}"
            iceberg = self.metadata(namespace, table)
            snapshot = iceberg.current_snapshot()
            assert snapshot is not None
            rows = self.query(
                self.reader,
                f"SELECT {', '.join(columns)} FROM {name} ORDER BY {columns[0]}",
            )
            schema = self.query(self.reader, f"SHOW COLUMNS FROM {name}")
            files = self.query(
                self.reader,
                f'SELECT file_format FROM {CATALOG}.{namespace}."{table}$files"',
            )
            observed[role] = {
                "manifest": {
                    "catalog": CATALOG,
                    "namespace": namespace,
                    "table": table,
                    "table_uuid": str(iceberg.metadata.table_uuid),
                    "snapshot_id": snapshot.snapshot_id,
                    "metadata_location": iceberg.metadata_location,
                    "row_count": len(rows),
                },
                "rows": rows,
                "schema": [row[:2] for row in schema],
                "format_version": iceberg.metadata.format_version,
                "formats": sorted({row[0] for row in files}),
            }
        return observed


@pytest.fixture
def stand(tmp_path, evidence):
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1", (
        "M07 requires DISCOVERY_ACCEPTANCE=1 and a running, bootstrapped Docker stack"
    )

    from pyiceberg.catalog import load_catalog
    from trino.dbapi import connect

    catalog = load_catalog(WAREHOUSE, type="rest", uri=CATALOG_URL, warehouse=WAREHOUSE)
    options = {
        "host": "localhost",
        "port": 8080,
        "request_timeout": 10,
        "max_attempts": 1,
    }
    with (
        closing(connect(user="fixture_writer", **options)) as writer,
        closing(connect(user="discovery_reader", **options)) as reader,
    ):
        live = FixtureStand(
            reader=reader.cursor(),
            writer=writer.cursor(),
            catalog=catalog,
            path=tmp_path,
            evidence=evidence,
        )
        try:
            yield live
        finally:
            try:
                live.cleanup()
            finally:
                evidence.record(query_ids=live.query_ids)


def _prefix():
    return f"m07_{uuid4().hex}"


def _check_dataset(stand, prefix, seed):
    manifest_bytes, truth_bytes = stand.files(prefix)
    manifest, truth = json.loads(manifest_bytes), json.loads(truth_bytes)
    evidence = stand.evidence
    evidence.check(
        f"{prefix} catalog profile",
        {"name": CATALOG, "warehouse": WAREHOUSE, "uri": CATALOG_URL},
        manifest["catalog"],
    )
    evidence.check(
        f"{prefix} manifest header",
        (1, prefix, seed),
        (manifest["format_version"], manifest["prefix"], manifest["seed"]),
    )
    evidence.check(
        f"{prefix} ground truth header",
        (1, seed),
        (truth["format_version"], truth["seed"]),
    )
    assert len(truth["relations"]) == 2
    assert all(type(relation["expected"]) is bool for relation in truth["relations"])
    relations = {
        (
            relation["source"]["table"],
            relation["source"]["column"],
            relation["target"]["table"],
            relation["target"]["column"],
        ): relation["expected"]
        for relation in truth["relations"]
    }
    assert relations == RELATIONS

    observed = stand.inspect(prefix)
    evidence.check(
        f"{prefix} manifest roles", sorted(TABLES), sorted(manifest["tables"])
    )
    evidence.check(
        f"{prefix} ordered rows",
        _rows(seed),
        {role: table["rows"] for role, table in observed.items()},
    )
    for role, table in observed.items():
        metadata = table["manifest"]
        columns = TABLES[role][2]
        assert UUID(metadata["table_uuid"]).int != 0
        assert type(metadata["snapshot_id"]) is int
        location = urlsplit(metadata["metadata_location"])
        assert location.scheme == "s3" and location.hostname == "discovery-test"
        assert not (location.username or location.password or location.query)
        evidence.check(
            f"{prefix} {role} manifest metadata",
            metadata,
            {key: manifest["tables"][role][key] for key in metadata},
        )
        evidence.check(f"{prefix} {role} Iceberg version", 2, table["format_version"])
        evidence.check(f"{prefix} {role} data format", ["PARQUET"], table["formats"])
        evidence.check(
            f"{prefix} {role} SQL columns",
            [
                [columns[0], "bigint"],
                [columns[1], "varchar" if role == "customers" else "bigint"],
            ],
            table["schema"],
        )
    customers = {row[0] for row in observed["customers"]["rows"]}
    assert len(customers) == len(observed["customers"]["rows"])
    assert {row[1] for row in observed["orders"]["rows"]} <= customers
    assert customers.isdisjoint(row[1] for row in observed["customer_events"]["rows"])
    evidence.record(
        **{f"{prefix}_seed_{seed}_ground_truth": truth},
    )
    return observed


def test_live_fixture_creation_reproducibility_and_reset(stand, evidence):
    first, second = _prefix(), _prefix()
    stand.cli(first, 7)
    stand.cli(second, 7)
    first_data = _check_dataset(stand, first, 7)
    second_data = _check_dataset(stand, second, 7)
    first_files = stand.files(first)
    second_files = stand.files(second)
    evidence.check(
        "seed 7 equivalent ground truth",
        json.loads(first_files[1]),
        json.loads(second_files[1]),
    )
    for role in TABLES:
        assert (
            first_data[role]["manifest"]["table_uuid"]
            != second_data[role]["manifest"]["table_uuid"]
        )

    stand.cli(first, 7, succeeds=False)
    evidence.check(
        "duplicate preserves Iceberg rows and metadata",
        first_data,
        stand.inspect(first),
    )
    evidence.check(
        "duplicate preserves both files", True, first_files == stand.files(first)
    )

    stand.cli(first, 8, reset=True)
    reset_data = _check_dataset(stand, first, 8)
    for role in TABLES:
        original = first_data[role]["manifest"]
        reset = reset_data[role]["manifest"]
        assert reset["namespace"] == original["namespace"]
        assert reset["table_uuid"] != original["table_uuid"]
        assert reset["snapshot_id"] != original["snapshot_id"]
    evidence.check(
        "second fixture unchanged by first reset", second_data, stand.inspect(second)
    )
    evidence.check(
        "second fixture files unchanged", True, second_files == stand.files(second)
    )
    metadata = [
        row["manifest"]
        for dataset in (first_data, second_data, reset_data)
        for row in dataset.values()
    ]
    evidence.record(
        seed=[7, 8],
        prefixes=[first, second],
        fixture_identities=metadata,
        snapshot_ids=[table["snapshot_id"] for table in metadata],
    )


@pytest.mark.parametrize("obstacle", ["extra_table", "extra_view", "replaced_table"])
def test_live_reset_rejects_changes_to_owned_namespaces(stand, evidence, obstacle):
    prefix = _prefix()
    stand.cli(prefix, 7)
    namespace = f"{prefix}_events"
    table = "customer_events" if obstacle == "replaced_table" else "outside_fixture"
    name = f"{CATALOG}.{namespace}.{table}"
    if obstacle == "extra_view":
        stand.query(stand.writer, f"CREATE VIEW {name} AS SELECT 91 AS event_id")
    else:
        if obstacle == "replaced_table":
            stand.drop_owned_table(namespace, table)
        stand.query(
            stand.writer,
            f"CREATE TABLE {name} (event_id BIGINT, customer_id BIGINT) "
            "WITH (format = 'PARQUET', format_version = 2)",
        )
        identity = str(stand.metadata(namespace, table).metadata.table_uuid)
        stand.track_table(namespace, table, identity)
        stand.query(stand.writer, f"INSERT INTO {name} VALUES (91, 92)")

    try:
        read_obstacle = f"SELECT * FROM {name} ORDER BY 1"
        original_data = stand.inspect(prefix)
        original_files = stand.files(prefix)
        foreign_rows = stand.query(stand.reader, read_obstacle)

        stand.cli(prefix, 8, reset=True, succeeds=False)

        evidence.check(
            "rejected reset leaves all fixture tables intact",
            original_data,
            stand.inspect(prefix),
        )
        evidence.check(
            "rejected reset leaves files intact",
            True,
            original_files == stand.files(prefix),
        )
        evidence.check(
            "rejected reset preserves unexpected object rows",
            foreign_rows,
            stand.query(stand.reader, read_obstacle),
        )
        if obstacle != "extra_view":
            evidence.check(
                "unexpected table retains physical identity",
                identity,
                str(stand.metadata(namespace, table).metadata.table_uuid),
            )
    finally:
        if obstacle == "extra_view":
            stand.query(stand.writer, f"DROP VIEW {name}")


@pytest.mark.parametrize("reset", [False, True])
def test_live_existing_empty_schema_is_not_owned(stand, evidence, reset):
    prefix = _prefix()
    namespace = f"{prefix}_sales"
    stand.query(stand.writer, f"CREATE SCHEMA {CATALOG}.{namespace}")
    stand.owned_namespaces.add(namespace)

    stand.cli(prefix, 7, reset=reset, succeeds=False)

    namespaces = stand.catalog.list_namespaces()
    evidence.check(
        "foreign empty namespace preserved",
        [(namespace,)],
        [
            path
            for path in namespaces
            if path[0] in {f"{prefix}_{suffix}" for suffix, _, _ in TABLES.values()}
        ],
    )
    evidence.check(
        "foreign namespace stays empty", [], stand.catalog.list_tables(namespace)
    )
    assert not (stand.fixtures_dir / prefix / "manifest.json").exists()
