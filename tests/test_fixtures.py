"""Offline contracts for the integration fixture generator."""

import socket
import sys
from contextlib import nullcontext
from importlib.metadata import version
from uuid import uuid4

import pytest


@pytest.fixture
def offline_cli(monkeypatch, tmp_path):
    from discovery.__main__ import main

    connections = []

    def unexpected_connection(_socket, address):
        connections.append(address)
        pytest.fail(f"unexpected connection to {address!r}")

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DISCOVERY_DATABASE_URL", raising=False)
    monkeypatch.setattr(socket.socket, "connect", unexpected_connection)
    monkeypatch.setattr(socket.socket, "connect_ex", unexpected_connection)

    def invoke(*args):
        monkeypatch.setattr(sys, "argv", ["discovery", *args])
        try:
            return main()
        except SystemExit as exit_request:
            return exit_request.code
        finally:
            assert not connections
            assert list(tmp_path.iterdir()) == []

    return invoke


def test_offline_fixture_help_without_database(offline_cli, capsys):
    assert offline_cli("fixtures", "--help") == 0
    help_text = capsys.readouterr().out
    assert all(option in help_text for option in ("--prefix", "--seed", "--reset"))


@pytest.mark.parametrize(
    "arguments",
    [
        (),
        ("--prefix", "example"),
        ("--seed", "7"),
        ("--prefix", "Alpha", "--seed", "7"),
        ("--prefix", "абв", "--seed", "7"),
        ("--prefix", "a.table", "--seed", "7"),
        ("--prefix", "", "--seed", "7"),
        ("--prefix", "a" * 41, "--seed", "7"),
        ("--prefix", "example", "--seed", "-1"),
        ("--prefix", "example", "--seed", "4294967296"),
        ("--prefix", "example", "--seed", "0x07"),
        ("--prefix", "example", "--seed", "7.5"),
    ],
)
def test_offline_cli_rejects_invalid_parameters_before_writes(
    offline_cli, capsys, arguments
):
    assert offline_cli("fixtures", *arguments) != 0
    error = capsys.readouterr().err
    assert "invalid choice: 'fixtures'" not in error
    assert "--prefix" in error or "--seed" in error


def test_offline_existing_cli_commands(offline_cli, capsys, monkeypatch):
    assert offline_cli("--version") == 0
    assert capsys.readouterr().out.strip() == version("discovery")
    assert offline_cli("check-config") != 0
    assert "DISCOVERY_DATABASE_URL" in capsys.readouterr().err
    monkeypatch.setenv("DISCOVERY_DATABASE_URL", "postgresql://localhost/discovery")
    assert offline_cli("check-config") == 0


@pytest.mark.parametrize("prefix", ["first", "a" * 40])
def test_offline_fixture_names_are_qualified_and_prefix_specific(prefix):
    from discovery.fixtures import fixture_names

    assert fixture_names(prefix) == {
        "customers": ("lakehouse", f"{prefix}_crm", "customers"),
        "orders": ("lakehouse", f"{prefix}_sales", "orders"),
        "customer_events": ("lakehouse", f"{prefix}_events", "customer_events"),
    }


@pytest.mark.parametrize("seed", [0, 7, 8, 4_294_967_295])
def test_offline_fixture_rows_have_known_keys_and_relation_semantics(seed):
    from discovery.fixtures import fixture_rows

    base = 1000 * seed
    original = fixture_rows(seed)
    observed = {role: list(rows) for role, rows in original.items()}

    assert observed == {
        "customers": [(base + 1, "Ada"), (base + 2, "Boris"), (base + 3, "Chen")],
        "orders": [(1, base + 1), (2, base + 2), (3, base + 2), (4, base + 3)],
        "customer_events": [(1, base + 101), (2, base + 102), (3, base + 103)],
    }
    for role, rows in observed.items():
        expected_types = (int, str) if role == "customers" else (int, int)
        assert all(tuple(map(type, row)) == expected_types for row in rows)
    customers = {row[0] for row in observed["customers"]}
    assert len(customers) == len(observed["customers"])
    assert {row[1] for row in observed["orders"]} <= customers
    assert customers.isdisjoint(row[1] for row in observed["customer_events"])


class ControlledFixtureStore:
    def __init__(self):
        self.namespaces = {}
        self.writes = []
        self.metadata_failure_namespace = None
        self.insert_failure_namespace = None

    def list_namespaces(self):
        return set(self.namespaces)

    def list_objects(self, namespace):
        return set(self.namespaces[namespace])

    def table_metadata(self, namespace, table):
        if namespace == self.metadata_failure_namespace:
            raise RuntimeError("metadata unavailable")
        return self.namespaces[namespace][table].copy()

    def create_namespace(self, namespace):
        self.writes.append(("create namespace", namespace))
        self.namespaces[namespace] = {}

    def create_table(self, namespace, table, columns):
        assert columns
        self.writes.append(("create table", namespace, table))
        self.namespaces[namespace][table] = {
            "table_uuid": str(uuid4()),
            "metadata_location": f"s3://discovery-test/{namespace}/{table}/metadata/metadata.json",
            "snapshot_id": None,
        }

    def insert_rows(self, namespace, table, rows):
        self.writes.append(("insert rows", namespace, table))
        if namespace == self.insert_failure_namespace:
            raise RuntimeError("insert failed")
        self.namespaces[namespace][table]["snapshot_id"] = len(self.writes)
        assert rows

    def drop_table(self, namespace, table):
        self.writes.append(("drop table", namespace, table))
        del self.namespaces[namespace][table]


@pytest.fixture
def fixture_store(monkeypatch):
    from discovery import fixtures

    store = ControlledFixtureStore()
    monkeypatch.setattr(fixtures, "_open_fixture_store", lambda: nullcontext(store))
    return store


@pytest.fixture
def fixture_writer(fixture_store, tmp_path):
    from discovery import fixtures

    def write(*, reset=False):
        return fixtures.write_fixtures("preflight", 7, reset=reset, output_dir=tmp_path)

    return write, fixture_store, fixtures.FixtureError


@pytest.mark.parametrize(
    ("artifacts_setting", "output_setting", "expected_output"),
    [
        pytest.param(None, None, "artifacts/fixtures", id="unset"),
        pytest.param("", None, "artifacts/fixtures", id="empty"),
        pytest.param("configured", None, "configured/fixtures", id="configured"),
        pytest.param("configured", "explicit", "explicit", id="explicit-output-dir"),
    ],
)
def test_offline_fixture_files_use_selected_output_directory(
    fixture_store,
    monkeypatch,
    tmp_path,
    artifacts_setting,
    output_setting,
    expected_output,
):
    from discovery.fixtures import write_fixtures

    checkout = tmp_path / "checkout"
    working_directory = checkout / "src"
    working_directory.mkdir(parents=True)
    (checkout / "pyproject.toml").write_text(
        '[project]\nname = "discovery"\n', encoding="utf-8"
    )
    monkeypatch.chdir(working_directory)
    if artifacts_setting is None:
        monkeypatch.delenv("DISCOVERY_ARTIFACTS_DIR", raising=False)
    elif artifacts_setting == "":
        monkeypatch.setenv("DISCOVERY_ARTIFACTS_DIR", "")
    else:
        monkeypatch.setenv("DISCOVERY_ARTIFACTS_DIR", str(tmp_path / artifacts_setting))
    options = (
        {} if output_setting is None else {"output_dir": tmp_path / output_setting}
    )
    expected_directory = tmp_path / expected_output / "preflight"

    manifest = write_fixtures("preflight", seed=7, **options)

    assert manifest.resolve() == expected_directory / "manifest.json"
    assert manifest.is_file()
    assert (expected_directory / "ground_truth.json").is_file()
    assert not list(checkout.rglob("manifest.json"))
    assert not list(checkout.rglob("ground_truth.json"))
    if output_setting is not None:
        assert not (tmp_path / artifacts_setting).exists()


@pytest.mark.parametrize("reset", [False, True])
def test_offline_existing_empty_namespace_blocks_writes(fixture_writer, reset):
    write, store, fixture_error = fixture_writer
    store.namespaces["preflight_sales"] = {}

    with pytest.raises(fixture_error):
        write(reset=reset)

    assert store.writes == []


@pytest.mark.parametrize(
    "obstacle",
    [
        "missing_manifest",
        "bad_manifest",
        "wrong_uuid",
        "extra_object",
        "metadata_failure",
    ],
)
def test_offline_reset_checks_complete_set_before_any_write(fixture_writer, obstacle):
    write, store, fixture_error = fixture_writer
    manifest = write()
    store.writes.clear()
    if obstacle == "missing_manifest":
        manifest.unlink()
    elif obstacle == "bad_manifest":
        manifest.write_text("{", encoding="utf-8")
    elif obstacle == "wrong_uuid":
        store.namespaces["preflight_events"]["customer_events"]["table_uuid"] = str(
            uuid4()
        )
    elif obstacle == "extra_object":
        store.namespaces["preflight_events"]["unexpected"] = {}
    else:
        store.metadata_failure_namespace = "preflight_events"
    previous_manifest = manifest.read_bytes() if manifest.exists() else None
    truth = manifest.with_name("ground_truth.json")
    previous_truth = truth.read_bytes()

    with pytest.raises(fixture_error):
        write(reset=True)

    assert store.writes == []
    assert (manifest.read_bytes() if manifest.exists() else None) == previous_manifest
    assert truth.read_bytes() == previous_truth


def test_offline_failed_insert_leaves_no_completed_manifest(fixture_writer, tmp_path):
    write, store, fixture_error = fixture_writer
    store.insert_failure_namespace = "preflight_events"

    with pytest.raises(fixture_error):
        write()

    assert ("insert rows", "preflight_events", "customer_events") in store.writes
    assert not (tmp_path / "preflight" / "manifest.json").exists()
