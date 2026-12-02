"""Configuration for the platform PostgreSQL engine."""

import os

from psycopg import OperationalError
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Dialect, Engine, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.pool import ConnectionPoolEntry

_DATABASE_URL_ENV = "DISCOVERY_DATABASE_URL"
_DRIVER = "postgresql+psycopg"


def create_discovery_engine(*, probe_timeouts: bool = False) -> Engine:
    """Build a lazy engine using the platform database URL."""
    database_url = os.environ.get(_DATABASE_URL_ENV)
    if database_url is None or database_url.strip() == "":
        raise ValueError(f"{_DATABASE_URL_ENV} is required")

    try:
        url = make_url(database_url)
    except (ArgumentError, ValueError):
        url = None

    if url is None or url.drivername != _DRIVER:
        raise ValueError(f"{_DATABASE_URL_ENV} must be a {_DRIVER} URL")

    if any(
        value is None or value == ""
        for value in (url.username, url.password, url.host, url.database)
    ):
        raise ValueError(
            f"{_DATABASE_URL_ENV} requires a username, password, host, and database"
        )

    if url.port is not None and not 1 <= url.port <= 65535:
        raise ValueError(f"{_DATABASE_URL_ENV} has an invalid port")

    if {"user", "password", "host", "hostaddr", "port", "dbname"} & url.query.keys():
        raise ValueError(
            f"{_DATABASE_URL_ENV} requires connection details in the URL authority and path"
        )

    if probe_timeouts:
        engine = create_engine(
            url,
            hide_parameters=True,
            pool_pre_ping=True,
            pool_timeout=3,
            connect_args={
                "connect_timeout": 3,
                "options": f"{url.query.get('options', '')} -c statement_timeout=3000",
            },
        )
    else:
        engine = create_engine(url, hide_parameters=True)
    event.listen(engine, "do_connect", _connect_without_credentials_in_errors)
    return engine


def _connect_without_credentials_in_errors(
    dialect: Dialect,
    _connection_record: ConnectionPoolEntry,
    connection_args: list[object],
    connection_params: dict[str, object],
) -> object:
    try:
        return dialect.connect(*connection_args, **connection_params)
    except OperationalError:
        pass

    raise OperationalError(
        "Could not connect to Discovery PostgreSQL or authenticate"
    ) from None
