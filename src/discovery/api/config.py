"""Environment settings for the Discovery HTTP process."""

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class ApiSettings:
    admin_token: str | None = field(repr=False)
    reader_token: str | None = field(repr=False)
    enable_acceptance_route: bool

    @classmethod
    def from_environment(cls) -> "ApiSettings":
        admin_token = os.environ.get("DISCOVERY_API_ADMIN_TOKEN") or None
        reader_token = os.environ.get("DISCOVERY_API_READER_TOKEN") or None
        if admin_token is not None and admin_token == reader_token:
            raise ValueError("Discovery API role tokens must be distinct")

        acceptance_flag = os.environ.get("DISCOVERY_API_ENABLE_ACCEPTANCE_ROUTE", "")
        return cls(
            admin_token=admin_token,
            reader_token=reader_token,
            enable_acceptance_route=acceptance_flag.lower() in {"1", "true"},
        )
