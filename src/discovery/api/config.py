"""Environment settings for the Discovery HTTP process."""

import json
import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class ApiSettings:
    admin_token: str | None = field(repr=False)
    reader_token: str | None = field(repr=False)
    enable_acceptance_route: bool
    reader_domains: frozenset[str] = frozenset()
    reader_tables: frozenset[str] = frozenset()
    swagger_ui_dir: Path | None = None

    @classmethod
    def from_environment(cls) -> "ApiSettings":
        admin_token = os.environ.get("DISCOVERY_API_ADMIN_TOKEN") or None
        reader_token = os.environ.get("DISCOVERY_API_READER_TOKEN") or None
        if admin_token is not None and admin_token == reader_token:
            raise ValueError("Discovery API role tokens must be distinct")

        acceptance_flag = os.environ.get("DISCOVERY_API_ENABLE_ACCEPTANCE_ROUTE", "")
        swagger_ui_dir = os.environ.get("DISCOVERY_SWAGGER_UI_DIR")
        return cls(
            admin_token=admin_token,
            reader_token=reader_token,
            enable_acceptance_route=acceptance_flag.lower() in {"1", "true"},
            reader_domains=_read_string_set("DISCOVERY_API_READER_DOMAINS"),
            reader_tables=_read_string_set("DISCOVERY_API_READER_TABLES"),
            swagger_ui_dir=Path(swagger_ui_dir) if swagger_ui_dir else None,
        )


def _read_string_set(name: str) -> frozenset[str]:
    value = os.environ.get(name)
    if value is None:
        return frozenset()
    try:
        entries = json.loads(value)
    except ValueError:
        entries = None
    if not isinstance(entries, list) or any(
        not isinstance(entry, str) or not entry.strip() or "\x00" in entry
        for entry in entries
    ):
        raise ValueError(f"{name} must be a JSON array of nonblank strings")
    return frozenset(entries)
