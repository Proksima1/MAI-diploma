import hashlib
import hmac
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit
from uuid import uuid4
from xml.etree import ElementTree

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
BUCKET = "discovery-test"
REGION = "us-east-1"
INTERNAL_ENDPOINT = "http://storage:8333"
PROBE_IMAGE = "curlimages/curl:8.12.1"
PAYLOAD = b"0123456789"
CREDENTIAL_VARIABLES = (
    "S3_ACCESS_KEY",
    "S3_SECRET_KEY",
    "S3_READER_ACCESS_KEY",
    "S3_READER_SECRET_KEY",
)


class Evidence(Protocol):
    def check(self, action: str, expected: object, actual: object) -> None: ...
    def record(self, **kwargs: object) -> None: ...


def _signed_headers(
    method: str,
    url: str,
    credentials: tuple[str, str],
    timestamp: str,
    body: bytes = b"",
    byte_range: str | None = None,
) -> dict[str, str]:
    location = urlsplit(url)
    assert not location.query
    access_key, secret_key = credentials
    headers = {
        "host": location.netloc,
        "x-amz-content-sha256": hashlib.sha256(body).hexdigest(),
        "x-amz-date": timestamp,
    }
    if byte_range:
        headers["range"] = byte_range

    signed_names = ";".join(sorted(headers))
    canonical_headers = "".join(f"{name}:{headers[name]}\n" for name in sorted(headers))
    canonical_request = "\n".join(
        (
            method,
            location.path,
            "",
            canonical_headers,
            signed_names,
            headers["x-amz-content-sha256"],
        )
    )
    date = timestamp[:8]
    scope = f"{date}/{REGION}/s3/aws4_request"
    request_digest = hashlib.sha256(canonical_request.encode()).hexdigest()
    string_to_sign = f"AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{request_digest}"
    signing_key = f"AWS4{secret_key}".encode()
    for component in (date, REGION, "s3", "aws4_request"):
        signing_key = hmac.digest(signing_key, component.encode(), "sha256")
    signature = hmac.digest(signing_key, string_to_sign.encode(), "sha256").hex()
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope},"
        f"SignedHeaders={signed_names},Signature={signature}"
    )
    return headers


def test_s3_signature_matches_aws_range_request() -> None:
    # AWS S3 SigV4 documentation, Example: GET Object.
    credentials = (
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    )

    headers = _signed_headers(
        "GET",
        "https://examplebucket.s3.amazonaws.com/test.txt",
        credentials,
        "20130524T000000Z",
        byte_range="bytes=0-9",
    )

    assert headers["authorization"] == (
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,"
        "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,"
        "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    )


@pytest.fixture
def m04_environment() -> tuple[str, tuple[str, str], tuple[str, str]]:
    required = ("COMPOSE_PROJECT_NAME", *CREDENTIAL_VARIABLES)
    missing = [name for name in required if not os.environ.get(name)]
    if os.environ.get("DISCOVERY_ACCEPTANCE") != "1":
        missing.insert(0, "DISCOVERY_ACCEPTANCE=1")
    if missing:
        pytest.fail(
            f"M04 requires a dedicated running Compose project and {', '.join(missing)}",
            pytrace=False,
        )
    endpoint = os.environ.get("S3_ENDPOINT", "http://localhost:8333").rstrip("/")
    url = urlsplit(endpoint)
    if (
        url.scheme != "http"
        or url.hostname not in {"localhost", "127.0.0.1", "::1"}
        or (url.path or url.query or url.fragment or url.username or url.password)
    ):
        pytest.fail("M04 requires a local loopback S3_ENDPOINT", pytrace=False)
    writer_key, writer_secret, reader_key, reader_secret = (
        os.environ[name] for name in CREDENTIAL_VARIABLES
    )
    if writer_key == reader_key:
        pytest.fail(
            "M04 requires distinct writer and discovery access keys", pytrace=False
        )
    return endpoint, (writer_key, writer_secret), (reader_key, reader_secret)


def _docker(action: str, *arguments: str, stdin: bytes | None = None) -> bytes:
    try:
        result = subprocess.run(
            ["docker", *arguments],
            cwd=ROOT,
            input=stdin,
            capture_output=True,
            timeout=90,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        pytest.fail(
            f"M04 Docker prerequisite unavailable while trying to {action}",
            pytrace=False,
        )
    if result.returncode:
        pytest.fail(
            f"M04 could not {action} (Docker exit {result.returncode})", pytrace=False
        )
    return result.stdout


def _compose(*arguments: str) -> tuple[str, ...]:
    return "compose", "-f", "compose.yaml", *arguments


def _storage_network() -> str:
    container_id = (
        _docker("locate the storage service", *_compose("ps", "-q", "storage"))
        .decode()
        .strip()
    )
    if not container_id:
        pytest.fail(
            "M04 requires the storage service running in COMPOSE_PROJECT_NAME",
            pytrace=False,
        )
    networks = json.loads(
        _docker(
            "inspect the storage network",
            "inspect",
            "-f",
            "{{json .NetworkSettings.Networks}}",
            container_id,
        )
    )
    for name, network in networks.items():
        if "storage" in (network.get("Aliases") or []):
            return name
    pytest.fail(
        "M04 storage has no Compose network with the storage DNS alias", pytrace=False
    )


def _timestamp() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def _request(
    client: httpx.Client,
    method: str,
    url: str,
    credentials: tuple[str, str] | None = None,
    *,
    body: bytes = b"",
    byte_range: str | None = None,
) -> httpx.Response:
    headers = (
        _signed_headers(method, url, credentials, _timestamp(), body, byte_range)
        if credentials
        else {}
    )
    try:
        return client.request(method, url, headers=headers, content=body)
    except httpx.RequestError:
        pytest.fail(
            "M04 S3 endpoint unavailable, check storage readiness and S3_ENDPOINT",
            pytrace=False,
        )


def _container_get(network: str, url: str, reader: tuple[str, str]) -> tuple[int, str]:
    headers = _signed_headers("GET", url, reader, _timestamp())
    config = "\n".join(
        f"header = {json.dumps(f'{name}: {value}')}" for name, value in headers.items()
    )
    output = _docker(
        "read S3 from a separate curl container",
        "run",
        "--rm",
        "-i",
        "--network",
        network,
        PROBE_IMAGE,
        "--silent",
        "--max-time",
        "15",
        "--config",
        "-",
        "--write-out",
        "\n%{http_code}",
        url,
        stdin=config.encode(),
    )
    body, status = output.rsplit(b"\n", 1)
    return int(status), _safe_body(body, PAYLOAD)


def _safe_body(body: bytes, expected: bytes) -> str:
    if body == expected:
        return body.decode()
    return f"unexpected body ({len(body)} bytes, sha256={hashlib.sha256(body).hexdigest()})"


def _s3_error(response: httpx.Response) -> tuple[int, str | None]:
    try:
        document = ElementTree.fromstring(response.content)
    except ElementTree.ParseError:
        return response.status_code, None
    return response.status_code, document.findtext("{*}Code")


def test_m04_live_storage_roles_range_and_persistence(
    m04_environment: tuple[str, tuple[str, str], tuple[str, str]],
    evidence: Evidence,
) -> None:
    endpoint, writer, reader = m04_environment
    network = _storage_network()
    key = f"m04-probe-{uuid4().hex}"
    outside_bucket = f"m04-outside-{uuid4().hex}"
    bucket_url = f"{endpoint}/{BUCKET}"
    object_url = f"{bucket_url}/{key}"
    evidence.record(
        storage_image="chrislusf/seaweedfs:4.36",
        bucket=BUCKET,
        fixture_key=key,
        fixture_bytes=len(PAYLOAD),
        fixture_sha256=hashlib.sha256(PAYLOAD).hexdigest(),
        host_endpoint=endpoint,
        container_endpoint=INTERNAL_ENDPOINT,
        range_requested="bytes=2-5",
    )

    with httpx.Client(timeout=10, trust_env=False) as client:
        bucket = _request(client, "HEAD", bucket_url, reader)
        evidence.check("reader sees bootstrapped bucket", 200, bucket.status_code)

        put = _request(client, "PUT", object_url, writer, body=PAYLOAD)
        evidence.check("writer uploads fixture", 200, put.status_code)
        denied_key_url = f"{object_url}-reader-write"
        try:
            full = _request(client, "GET", object_url, reader)
            evidence.check(
                "reader gets fixture from host",
                [200, PAYLOAD.decode()],
                [full.status_code, _safe_body(full.content, PAYLOAD)],
            )
            partial = _request(
                client, "GET", object_url, reader, byte_range="bytes=2-5"
            )
            evidence.check(
                "reader gets requested range",
                [206, "bytes 2-5/10", "2345"],
                [
                    partial.status_code,
                    partial.headers.get("content-range"),
                    _safe_body(partial.content, b"2345"),
                ],
            )
            status, contents = _container_get(
                network, f"{INTERNAL_ENDPOINT}/{BUCKET}/{key}", reader
            )
            evidence.check(
                "reader gets fixture from separate container",
                [200, PAYLOAD.decode()],
                [status, contents],
            )

            denied = _request(client, "PUT", denied_key_url, reader, body=PAYLOAD)
            if denied.is_success:
                _request(client, "DELETE", denied_key_url, writer)
            evidence.check(
                "reader cannot upload", [403, "AccessDenied"], list(_s3_error(denied))
            )
            outside_url = f"{endpoint}/{outside_bucket}"
            outside = _request(
                client, "PUT", f"{outside_url}/{key}", writer, body=PAYLOAD
            )
            evidence.check(
                "writer cannot upload outside its bucket",
                [403, "AccessDenied"],
                list(_s3_error(outside)),
            )
            create = _request(client, "PUT", outside_url, writer)
            evidence.check(
                "writer cannot create buckets",
                [403, "AccessDenied"],
                list(_s3_error(create)),
            )
            anonymous = _request(client, "GET", object_url)
            evidence.check(
                "anonymous reader is denied",
                [403, "AccessDenied"],
                list(_s3_error(anonymous)),
            )

            unchanged = _request(client, "GET", object_url, reader)
            evidence.check(
                "fixture survives denied requests",
                [200, PAYLOAD.decode()],
                [unchanged.status_code, _safe_body(unchanged.content, PAYLOAD)],
            )
            _docker("restart storage", *_compose("restart", "storage"))
            _docker(
                "wait for storage health",
                *_compose("up", "-d", "--wait", "--wait-timeout", "60", "storage"),
            )
            after_restart = _request(client, "GET", object_url, reader)
            evidence.check(
                "reader gets the original fixture after restart",
                [200, PAYLOAD.decode()],
                [after_restart.status_code, _safe_body(after_restart.content, PAYLOAD)],
            )
        finally:
            deleted = _request(client, "DELETE", object_url, writer)

        evidence.check("writer deletes fixture", 204, deleted.status_code)
        missing = _request(client, "GET", object_url, reader)
        evidence.check("deleted fixture is absent", 404, missing.status_code)
