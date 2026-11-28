"""Collect milestone evidence and write acceptance reports at pytest session end."""

import hashlib
import json
import os
import platform
import re
import shlex
import subprocess
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import pytest

from discovery.artifacts import artifacts_dir

MILESTONE_FILE = re.compile(r"test_(m\d{2})\.py")
CREDENTIAL_URL = re.compile(r"([a-z][a-z0-9+.-]*://)[^\s/?#]*@", re.IGNORECASE)
SENSITIVE_FIELD = re.compile(
    r"password|passwd|secret|token|credential|database[_-]url",
    re.IGNORECASE,
)
SENSITIVE_ASSIGNMENT = re.compile(
    r"(\b[\w-]*(?:password|passwd|secret|token|credential|database[_-]url)[\w-]*\s*=)"
    r"[^\s&;,]+",
    re.IGNORECASE,
)


def _safe_text(text: str) -> str:
    database_url = os.environ.get("DISCOVERY_DATABASE_URL", "")
    if database_url.strip() != "":
        text = text.replace(database_url, "[redacted]")
    text = CREDENTIAL_URL.sub(r"\1[redacted]@", text)
    return SENSITIVE_ASSIGNMENT.sub(r"\1[redacted]", text)


def _safe_value(value: Any) -> Any:
    if isinstance(value, (str, Path)):
        return _safe_text(str(value))
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, dict):
        return {
            key: "[redacted]" if SENSITIVE_FIELD.search(key) else _safe_value(item)
            for raw_key, item in value.items()
            if isinstance(raw_key, (str, int))
            and (key := _safe_text(str(raw_key))) != ""
        }
    if isinstance(value, (list, tuple)):
        return [_safe_value(item) for item in value]
    return f"<{type(value).__name__}>"


@dataclass
class Evidence:
    checks: list[dict[str, Any]] = field(default_factory=list)
    observations: dict[str, Any] = field(default_factory=dict)

    def check(self, action: str, expected: Any, actual: Any) -> None:
        passed = bool(expected == actual)
        self.checks.append(
            {
                "action": _safe_text(action),
                "expected": _safe_value(expected),
                "actual": _safe_value(actual),
                "status": "pass" if passed else "fail",
            }
        )
        assert passed, f"Evidence check failed: {_safe_text(action)}"

    def record(self, **kwargs: Any) -> None:
        self.observations.update(_safe_value(kwargs))


@dataclass
class TestEvidence:
    evidence: Evidence = field(default_factory=Evidence)
    phases: dict[str, str] = field(default_factory=dict)

    def as_report(self) -> dict[str, Any]:
        passed = all(
            self.phases.get(phase) == "passed"
            for phase in ("setup", "call", "teardown")
        )
        return {
            "status": "pass" if passed else "fail",
            "phases": self.phases,
            "checks": self.evidence.checks,
            "evidence": self.evidence.observations,
        }


@dataclass
class AcceptanceSession:
    milestones: dict[str, dict[str, TestEvidence]] = field(default_factory=dict)
    collection_failed: bool = False

    def register(self, nodeid: str) -> TestEvidence | None:
        milestone = _milestone(nodeid)
        if milestone is None:
            return None
        tests = self.milestones.setdefault(milestone, {})
        return tests.setdefault(nodeid, TestEvidence())

    def pytest_collectreport(self, report: pytest.CollectReport) -> None:
        if report.failed:
            self.collection_failed = True
            milestone = _milestone(report.nodeid)
            if milestone is not None:
                self.milestones.setdefault(milestone, {})

    def pytest_collection_modifyitems(self, items: list[pytest.Item]) -> None:
        for item in items:
            self.register(item.nodeid)

    def pytest_deselected(self, items: list[pytest.Item]) -> None:
        for item in items:
            test = self.register(item.nodeid)
            if test is not None:
                test.phases["selection"] = "deselected"

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        test = self.register(report.nodeid)
        if test is not None:
            outcome: str = report.outcome
            if hasattr(report, "wasxfail"):
                outcome = "xpass" if report.passed else "xfail"
            test.phases[report.when] = outcome


def _milestone(nodeid: str) -> str | None:
    path = nodeid.split("::", maxsplit=1)[0]
    match = MILESTONE_FILE.fullmatch(Path(path).name)
    return match.group(1).upper() if match is not None else None


SESSION = pytest.StashKey[AcceptanceSession]()


def pytest_configure(config: pytest.Config) -> None:
    acceptance = AcceptanceSession()
    config.stash[SESSION] = acceptance
    config.pluginmanager.register(acceptance)
    for argument in config.args:
        milestone = _milestone(argument)
        if milestone is not None:
            acceptance.milestones.setdefault(milestone, {})


@pytest.fixture
def evidence(request: pytest.FixtureRequest) -> Evidence:
    test = request.config.stash[SESSION].register(request.node.nodeid)
    if test is None:
        return Evidence()
    return test.evidence


def _run_metadata_command(root: Path, *args: str) -> str | None:
    try:
        return subprocess.check_output(
            args, cwd=root, stderr=subprocess.DEVNULL, text=True, timeout=5
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _report_metadata(config: pytest.Config) -> dict[str, Any]:
    root = config.rootpath
    git_status = _run_metadata_command(root, "git", "status", "--porcelain")
    try:
        package_version = version("discovery")
    except PackageNotFoundError:
        package_version = None
    lock_hashes = {
        lock.stem: hashlib.sha256(lock.read_bytes()).hexdigest()
        for lock in sorted((root / "requirements").glob("*.lock"))
    }
    config_file = config.inipath
    return {
        "schema_version": 1,
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "command": _safe_text(shlex.join(("pytest", *config.invocation_params.args))),
        "code": {
            "revision": _run_metadata_command(root, "git", "rev-parse", "HEAD"),
            "dirty": git_status != "" if git_status is not None else None,
        },
        "configuration": {
            "file": config_file.name if config_file is not None else None,
            "sha256": (
                hashlib.sha256(config_file.read_bytes()).hexdigest()
                if config_file is not None
                else None
            ),
        },
        "versions": {
            "package": package_version,
            "python": platform.python_version(),
            "uv": _run_metadata_command(root, "uv", "--version"),
        },
        "platform": {"system": platform.system(), "machine": platform.machine()},
        "lock_sha256": lock_hashes,
    }


def _summarize_observations(tests: dict[str, TestEvidence]) -> dict[str, Any]:
    observations: dict[str, list[Any]] = {}
    for test in tests.values():
        for name, value in test.evidence.observations.items():
            values = observations.setdefault(name, [])
            if name in {"fixture_identities", "snapshot_ids"} and isinstance(
                value, list
            ):
                values.extend(item for item in value if item not in values)
            elif value not in values:
                values.append(value)

    summary: dict[str, Any] = {
        "seed": None,
        "fixture_identities": [],
        "snapshot_ids": [],
    }
    for name, values in observations.items():
        if name in {"fixture_identities", "snapshot_ids"} or len(values) != 1:
            summary[name] = values
        else:
            summary[name] = values[0]
    return summary


def _write_report(path: Path, report: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(report, temporary, ensure_ascii=False, indent=2)
            temporary.write("\n")
        temporary_path.replace(path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


@pytest.fixture
def acceptance_artifacts(pytestconfig: pytest.Config) -> Path:
    return _acceptance_artifacts(pytestconfig)


def _acceptance_artifacts(config: pytest.Config) -> Path:
    return artifacts_dir(config.rootpath) / "acceptance"


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    acceptance = session.config.stash[SESSION]
    if len(acceptance.milestones) == 0:
        return

    metadata = _report_metadata(session.config)
    for milestone, tests in sorted(acceptance.milestones.items()):
        test_reports = {
            _safe_text(nodeid): test.as_report() for nodeid, test in tests.items()
        }
        passed = (
            len(test_reports) > 0
            and not acceptance.collection_failed
            and exitstatus in (pytest.ExitCode.OK, pytest.ExitCode.TESTS_FAILED)
            and all(test["status"] == "pass" for test in test_reports.values())
        )
        report = {
            **_summarize_observations(tests),
            **metadata,
            "milestone": milestone,
            "status": "pass" if passed else "fail",
            "collection_failed": acceptance.collection_failed,
            "tests": test_reports,
        }
        path = _acceptance_artifacts(session.config) / milestone / "report.json"
        _write_report(path, report)


@pytest.fixture
def host_rest_catalog():
    """Keep the host's explicit FileIO identity across REST load and refresh."""
    from types import MappingProxyType

    from pyiceberg.catalog.rest import RestCatalog

    class HostRestCatalog(RestCatalog):
        def __init__(self, name, **properties):
            self.host_io_properties = MappingProxyType(
                {
                    key: value
                    for key, value in properties.items()
                    if key.startswith("s3.") or key == "py-io-impl"
                }
            )
            super().__init__(name, **properties)

        def _load_file_io(self, properties=None, location=None):
            return super()._load_file_io(
                {
                    **({} if properties is None else properties),
                    **self.host_io_properties,
                },
                location,
            )

    return HostRestCatalog


@pytest.fixture
def read_metadata_json():
    """Independent JSON oracle for both Iceberg metadata compression formats."""
    import gzip

    def read(stream):
        content = stream.read()
        if content.startswith(b"\x1f\x8b"):
            content = gzip.decompress(content)
        return json.loads(content)

    return read
