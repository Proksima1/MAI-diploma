import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Iterator
from importlib.metadata import version
from pathlib import Path
from typing import Protocol

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATABASE_SETTING = "DISCOVERY_DATABASE_URL"
DEV_PACKAGES = {"pytest", "hypothesis", "ruff", "mypy"}
EXPERIMENT_PACKAGES = {"numpy", "scipy", "scikit-learn"}
RUNTIME_PACKAGES = {
    "alembic",
    "fastapi",
    "httpx",
    "prometheus-client",
    "psycopg",
    "psycopg-binary",
    "pyarrow",
    "pydantic",
    "pydantic-settings",
    "pyiceberg",
    "rapidfuzz",
    "sqlalchemy",
    "sqlglot",
    "structlog",
    "tenacity",
    "trino",
    "uvicorn",
}
DISCOVERY_VERSION = "0.1.0"


class Evidence(Protocol):
    def check(self, action: str, expected: object, actual: object) -> None: ...


def _subprocess_environment() -> dict[str, str]:
    environment = os.environ.copy()
    for name in ("PYTHONHOME", "PYTHONPATH", "PYTEST_ADDOPTS"):
        environment.pop(name, None)
    return environment


def _run(
    command: list[str], *, cwd: Path, environment: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )


def _canonical_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _locked_versions(lock: Path) -> dict[str, str]:
    contents = lock.read_text(encoding="utf-8").replace("\\\n", " ")
    versions = {}
    for line in contents.splitlines():
        requirement = line.strip()
        if requirement == "" or requirement.startswith("#"):
            continue
        pinned, *options = requirement.split()
        assert any(
            re.fullmatch(r"--hash=sha256:[0-9a-f]{64}", option) for option in options
        )
        package, version = pinned.split("==")
        versions[_canonical_name(package.split("[", 1)[0])] = version
    return versions


@pytest.fixture(scope="module")
def uv_environment(tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
    environment = _subprocess_environment()
    environment.setdefault("UV_CACHE_DIR", str(tmp_path_factory.mktemp("uv-cache")))
    return environment


@pytest.fixture(scope="module")
def discovery_wheel(
    tmp_path_factory: pytest.TempPathFactory, uv_environment: dict[str, str]
) -> Path:
    output = tmp_path_factory.mktemp("discovery-dist")
    build = _run(
        ["uv", "build", "--wheel", "--python", "3.13.14", "--out-dir", str(output)],
        cwd=PROJECT_ROOT,
        environment=uv_environment,
    )
    assert build.returncode == 0, f"uv build --wheel exited with {build.returncode}"
    (wheel,) = output.glob("*.whl")
    return wheel


class TestInstalledProfiles:
    @pytest.mark.parametrize(
        ("profile", "extra_packages", "excluded_packages"),
        [
            ("runtime", set(), DEV_PACKAGES | EXPERIMENT_PACKAGES),
            ("dev", DEV_PACKAGES, EXPERIMENT_PACKAGES),
            ("experiment", EXPERIMENT_PACKAGES, DEV_PACKAGES),
        ],
        ids=["runtime", "dev", "experiment"],
    )
    def test_locked_profile_installs_in_isolated_venv(
        self,
        profile: str,
        extra_packages: set[str],
        excluded_packages: set[str],
        discovery_wheel: Path,
        uv_environment: dict[str, str],
        tmp_path: Path,
        evidence: Evidence,
    ) -> None:
        lock = PROJECT_ROOT / "requirements" / f"{profile}.lock"
        expected_packages = _locked_versions(lock)
        venv = tmp_path / "venv"
        python = str(venv / "bin" / "python")
        environment = uv_environment.copy()
        environment.pop(DATABASE_SETTING, None)

        steps = {
            "create isolated venv": ["uv", "venv", "--python", "3.13.14", str(venv)],
            "install locked wheels with hashes": [
                "uv",
                "pip",
                "install",
                "--python",
                python,
                "--only-binary",
                ":all:",
                "--require-hashes",
                "-r",
                str(lock),
            ],
            "install discovery wheel": [
                "uv",
                "pip",
                "install",
                "--python",
                python,
                "--no-deps",
                str(discovery_wheel),
            ],
            "check installed package compatibility": [
                "uv",
                "pip",
                "check",
                "--python",
                python,
            ],
        }
        for step, command in steps.items():
            execution = _run(command, cwd=tmp_path, environment=environment)
            evidence.check(f"{profile}: {step} exit code", 0, execution.returncode)

        inventory = _run(
            [
                python,
                "-c",
                (
                    "import importlib.metadata as md, json, site, sys; "
                    "print(json.dumps({'prefix': sys.prefix, 'base_prefix': sys.base_prefix, "
                    "'user_site': site.ENABLE_USER_SITE, "
                    "'packages': {dist.metadata['Name']: dist.version for dist in md.distributions()}}))"
                ),
            ],
            cwd=tmp_path,
            environment=environment,
        )
        evidence.check("installed package inventory exit code", 0, inventory.returncode)
        observed = json.loads(inventory.stdout)
        installed = {
            _canonical_name(name): version
            for name, version in observed["packages"].items()
        }
        evidence.check("interpreter belongs to new venv", str(venv), observed["prefix"])
        evidence.check(
            "interpreter uses a separate base prefix",
            True,
            observed["base_prefix"] != str(venv),
        )
        evidence.check("user site-packages enabled", False, observed["user_site"])
        config = (venv / "pyvenv.cfg").read_text(encoding="utf-8").lower()
        evidence.check(
            "global site-packages disabled",
            True,
            "include-system-site-packages = false" in config,
        )
        evidence.check(
            "installed locked versions",
            expected_packages | {"discovery": DISCOVERY_VERSION},
            installed,
        )
        evidence.check(
            "missing required packages",
            [],
            sorted((RUNTIME_PACKAGES | extra_packages) - installed.keys()),
        )
        evidence.check(
            "installed packages from excluded profiles",
            [],
            sorted(excluded_packages & installed.keys()),
        )

        version = _run(
            [python, "-m", "discovery", "--version"],
            cwd=tmp_path,
            environment=environment,
        )
        evidence.check("installed CLI version exit code", 0, version.returncode)
        evidence.check(
            "CLI prints installed metadata version",
            True,
            installed["discovery"] in version.stdout.split(),
        )


class TestDiscoveryCli:
    def test_version_uses_installed_metadata_without_database_setting(
        self, tmp_path: Path, evidence: Evidence
    ) -> None:
        environment = _subprocess_environment()
        environment.pop(DATABASE_SETTING, None)

        execution = _run(
            [sys.executable, "-m", "discovery", "--version"],
            cwd=tmp_path,
            environment=environment,
        )

        evidence.check(
            "CLI version exit code without configuration", 0, execution.returncode
        )
        evidence.check(
            "CLI prints installed metadata version",
            True,
            version("discovery") in execution.stdout.split(),
        )

    @pytest.mark.parametrize(
        "value", [None, "", " \t "], ids=["missing", "empty", "whitespace"]
    )
    def test_check_config_rejects_missing_or_blank_database_url(
        self, value: str | None, tmp_path: Path, evidence: Evidence
    ) -> None:
        environment = _subprocess_environment()
        environment.pop(DATABASE_SETTING, None)
        if value is not None:
            environment[DATABASE_SETTING] = value

        execution = _run(
            [sys.executable, "-m", "discovery", "check-config"],
            cwd=tmp_path,
            environment=environment,
        )

        evidence.check(
            "invalid configuration rejected", True, execution.returncode != 0
        )
        evidence.check(
            "stderr identifies missing setting",
            True,
            DATABASE_SETTING in execution.stderr,
        )

    def test_check_config_accepts_nonempty_database_url_without_printing_it(
        self, tmp_path: Path, evidence: Evidence
    ) -> None:
        secret = "m01-fake-password-7d3f98"
        environment = _subprocess_environment()
        environment[DATABASE_SETTING] = f"postgresql://m01:{secret}@127.0.0.1:1/m01"

        execution = _run(
            [sys.executable, "-m", "discovery", "check-config"],
            cwd=tmp_path,
            environment=environment,
        )

        evidence.check(
            "configured CLI exit code without database service", 0, execution.returncode
        )
        evidence.check(
            "fake password appears in output",
            False,
            secret in execution.stdout or secret in execution.stderr,
        )


class TestStaticChecks:
    @pytest.fixture
    def tool_environment(self) -> dict[str, str]:
        environment = _subprocess_environment()
        environment["PATH"] = (
            f"{Path(sys.executable).parent}{os.pathsep}{environment['PATH']}"
        )
        return environment

    def test_static_checks_pass_in_dev_environment(
        self, tool_environment: dict[str, str], evidence: Evidence
    ) -> None:
        execution = _run(
            ["bash", "scripts/check.sh"], cwd=PROJECT_ROOT, environment=tool_environment
        )

        evidence.check("Ruff and mypy check command exit code", 0, execution.returncode)

    @pytest.mark.parametrize(
        ("directory", "source", "diagnostic"),
        [
            ("src/discovery", "print(undefined_m01_name)\n", "F821"),
            ("tests", "m01_number: int = 'm01 string'\n", "[assignment]"),
        ],
        ids=["ruff", "mypy"],
    )
    def test_static_checks_fail_when_a_tool_reports_a_violation(
        self,
        directory: str,
        source: str,
        diagnostic: str,
        tool_environment: dict[str, str],
        tmp_path: Path,
        evidence: Evidence,
    ) -> None:
        for filename in ("pyproject.toml", "scripts/check.sh"):
            destination = tmp_path / filename
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(PROJECT_ROOT / filename, destination)
        bad_file = tmp_path / directory / "m01_invalid.py"
        bad_file.parent.mkdir(parents=True)
        bad_file.write_text(source, encoding="utf-8")
        (tmp_path / "src").mkdir(exist_ok=True)
        (tmp_path / "tests").mkdir(exist_ok=True)
        (tmp_path / "src" / "m01_valid.py").touch()

        execution = _run(
            ["bash", "scripts/check.sh"], cwd=tmp_path, environment=tool_environment
        )

        evidence.check(
            "static check violation produces nonzero status",
            True,
            execution.returncode != 0,
        )
        evidence.check(
            "failing tool emits expected diagnostic",
            True,
            diagnostic in execution.stdout + execution.stderr,
        )


def _objects_in_json(value: object) -> Iterator[dict[str, object]]:
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _objects_in_json(child)
    elif isinstance(value, list):
        for child in value:
            yield from _objects_in_json(child)


class TestAcceptanceReport:
    @pytest.mark.parametrize(
        ("source", "expected_exit", "has_failed_comparison"),
        [
            ("def test_probe(evidence): evidence.check('probe', 1, 2)\n", 1, True),
            (
                "import pytest\n\ndef test_probe(): pytest.skip('synthetic skip')\n",
                0,
                False,
            ),
            (
                "import pytest\n\n@pytest.mark.xfail\ndef test_probe(): assert False\n",
                0,
                False,
            ),
            (
                "import pytest\n\n@pytest.mark.xfail(strict=False)\ndef test_probe(): pass\n",
                0,
                False,
            ),
            ("# No tests collected\n", 5, False),
            ("def test_probe(\n", 2, False),
            (
                (
                    "import pytest\n\n@pytest.fixture\ndef probe(): raise RuntimeError('setup')\n"
                    "def test_probe(probe): pass\n"
                ),
                1,
                False,
            ),
            (
                (
                    "import pytest\n\n@pytest.fixture\ndef probe():\n    yield\n"
                    "    raise RuntimeError('teardown')\ndef test_probe(probe): pass\n"
                ),
                1,
                False,
            ),
        ],
        ids=[
            "assertion",
            "skip",
            "xfail",
            "xpass",
            "empty",
            "collection",
            "setup",
            "teardown",
        ],
    )
    def test_new_failed_run_overwrites_previous_pass_report(
        self,
        source: str,
        expected_exit: int,
        has_failed_comparison: bool,
        tmp_path: Path,
        evidence: Evidence,
    ) -> None:
        (tmp_path / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
        synthetic = tmp_path / "tests" / "acceptance" / "test_m98.py"
        synthetic.parent.mkdir(parents=True)
        shutil.copyfile(
            Path(__file__).with_name("conftest.py"), synthetic.with_name("conftest.py")
        )
        synthetic.write_text(
            "def test_probe(evidence):\n"
            "    evidence.record(seed=1703, fixture_identities=['probe-fixture'])\n"
            "    evidence.check('probe', 1, 1)\n",
            encoding="utf-8",
        )
        artifact_root = tmp_path / "probe-artifacts"
        report = artifact_root / "acceptance" / "M98" / "report.json"
        command = [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            str(synthetic.relative_to(tmp_path)),
        ]
        environment = _subprocess_environment()
        environment["DISCOVERY_ARTIFACTS_DIR"] = str(artifact_root)
        environment["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
        environment["PYTHONDONTWRITEBYTECODE"] = "1"

        passing = _run(command, cwd=tmp_path, environment=environment)
        assert passing.returncode == 0, passing.stdout + passing.stderr
        passing_report = json.loads(report.read_text(encoding="utf-8"))
        assert passing_report["status"] == "pass"
        assert any(
            item.get("seed") == 1703 for item in _objects_in_json(passing_report)
        )
        assert "probe-fixture" in report.read_text(encoding="utf-8")

        synthetic.write_text(source, encoding="utf-8")
        failing = _run(command, cwd=tmp_path, environment=environment)
        document = json.loads(report.read_text(encoding="utf-8"))

        # The reporting hook may also make an otherwise successful pytest invocation fail.
        valid_exits = {expected_exit, 1} if expected_exit == 0 else {expected_exit}
        evidence.check(
            "synthetic pytest exit matches outcome",
            True,
            failing.returncode in valid_exits,
        )
        evidence.check("report identifies milestone", "M98", document["milestone"])
        evidence.check("report replaces pass with failure", "fail", document["status"])
        required = {"schema_version", "seed", "fixture_identities", "snapshot_ids"}
        evidence.check("missing report fields", [], sorted(required - document.keys()))
        if has_failed_comparison:
            node_id = "tests/acceptance/test_m98.py::test_probe"
            evidence.check(
                "report includes failed test node ID",
                True,
                node_id in json.dumps(document),
            )
            comparison_logged = any(
                item.get("action") == "probe"
                and item.get("expected") == 1
                and item.get("actual") == 2
                for item in _objects_in_json(document)
            )
            evidence.check(
                "report records expected and actual values before assertion",
                True,
                comparison_logged,
            )
