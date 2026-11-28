"""REST operations used by the isolated OpenMetadata demonstration."""

import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from email.utils import format_datetime, parsedate_to_datetime
from threading import Lock
from types import TracebackType
from typing import Any, Self
from urllib.parse import quote, urlsplit

import httpx

type JsonObject = dict[str, Any]
type JoinBucket = frozenset[tuple[str, str]]
type JoinIdentity = tuple[str, str, str, date]

_API_PREFIX = "/api/v1/"
_JOIN_WINDOW_DAYS = 30
_FQN_COMPONENT = r'(?:"[^"]+"|[^."]+)'
_FQN_PATTERN = re.compile(
    rf"{_FQN_COMPONENT}(?:\.{_FQN_COMPONENT})*\.({_FQN_COMPONENT})"
)
_HTTP_ERROR_KINDS = {
    400: "validation",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    409: "conflict",
    422: "validation",
    429: "rate_limited",
}


class OpenMetadataError(Exception):
    def __init__(
        self,
        kind: str,
        description: str,
        *,
        status_code: int | None = None,
        retry_after: int | str | None = None,
        ambiguous: bool = False,
    ) -> None:
        self.kind = kind
        self.status_code = status_code
        self.retry_after = retry_after
        self.ambiguous = ambiguous
        super().__init__(description)


@dataclass(frozen=True)
class ObservedJoin:
    query_id: str
    completed_at: datetime
    source_table_id: str
    source_column: str
    target_table_id: str
    target_column_fqn: str


@dataclass(frozen=True)
class DemoJoinScope:
    enabled: bool
    origin: str
    audience_id: str
    table_audiences: Mapping[str, str]
    allowed_columns: Mapping[str, Collection[str]]
    retired: bool = False


def _parse_url(value: str) -> httpx.URL:
    try:
        parsed = urlsplit(value)
        url = httpx.URL(value)
    except (ValueError, httpx.InvalidURL):
        raise OpenMetadataError(
            "validation", "Invalid OpenMetadata server URL"
        ) from None
    if (
        url.scheme not in {"https", "http"}
        or url.host == ""
        or parsed.username is not None
        or "?" in value
        or "#" in value
        or re.search(r"[\s\\]", value) is not None
        or "/api/v1" in url.path.rstrip("/")
    ):
        raise OpenMetadataError("validation", "Invalid OpenMetadata server URL")
    if url.scheme == "http" and url.host not in {"localhost", "127.0.0.1", "::1"}:
        raise OpenMetadataError(
            "validation", "OpenMetadata requires HTTPS outside loopback"
        )
    return url


def _url_origin(url: httpx.URL) -> tuple[str, str, int | None]:
    return url.scheme, url.host, url.port


def _path_segment(value: str) -> str:
    if not isinstance(value, str) or value.strip() == "" or value in {".", ".."}:
        raise OpenMetadataError(
            "validation", "Missing or invalid OpenMetadata identifier"
        )
    return quote(value, safe="")


def _retry_after(value: str | None) -> int | str | None:
    if value is None:
        return None
    value = value.strip()
    if re.fullmatch(r"[0-9]{1,18}", value) is not None:
        return int(value)
    try:
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        return format_datetime(retry_at.astimezone(UTC), usegmt=True)
    except (ValueError, OverflowError, TypeError):
        return None


class OpenMetadataClient:
    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 10.0,
    ) -> None:
        url = _parse_url(base_url)
        if re.fullmatch(r"[!-~]+", token) is None:
            raise OpenMetadataError(
                "validation", "Missing or invalid OpenMetadata token"
            )
        self._origin = _url_origin(url)
        self._http = httpx.Client(
            base_url=str(url).rstrip("/") + _API_PREFIX,
            headers={"Authorization": f"Bearer {token}"},
            transport=transport,
            timeout=httpx.Timeout(timeout),
            follow_redirects=False,
            trust_env=False,
        )
        self._join_lock = Lock()
        self._join_attempts: dict[str, JoinIdentity] = {}
        self._join_buckets: dict[JoinBucket, str] = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def _request(
        self,
        method: str,
        path: str,
        operation: str,
        *,
        statuses: Collection[int] = (200,),
        params: Mapping[str, str] | None = None,
        payload: JsonObject | list[JsonObject] | None = None,
        content_type: str | None = None,
    ) -> JsonObject | None:
        is_mutation = method != "GET"
        headers = {"Content-Type": content_type} if content_type is not None else None
        try:
            response = self._http.request(
                method, path, params=params, json=payload, headers=headers
            )
        except httpx.RequestError:
            raise OpenMetadataError(
                "transport", operation, ambiguous=is_mutation
            ) from None
        status = response.status_code
        if status not in statuses:
            kind = _HTTP_ERROR_KINDS.get(
                status, "server" if 500 <= status < 600 else "protocol"
            )
            raise OpenMetadataError(
                kind,
                operation,
                status_code=status,
                retry_after=_retry_after(response.headers.get("Retry-After"))
                if status == 429
                else None,
                ambiguous=is_mutation and (kind == "server" or 200 <= status < 300),
            )
        if status == 204:
            if response.content == b"":
                return None
            raise OpenMetadataError(
                "protocol", operation, status_code=status, ambiguous=is_mutation
            )
        try:
            body = response.json()
        except (ValueError, UnicodeError):
            raise OpenMetadataError(
                "protocol", operation, status_code=status, ambiguous=is_mutation
            ) from None
        if not isinstance(body, dict):
            raise OpenMetadataError(
                "protocol", operation, status_code=status, ambiguous=is_mutation
            )
        return body

    def get_table(self, table_id: str) -> JsonObject:
        return self._get_object(
            f"tables/{_path_segment(table_id)}",
            "Read table",
            params={"fields": "extension,joins"},
        )

    def _get_object(
        self, path: str, operation: str, *, params: Mapping[str, str]
    ) -> JsonObject:
        body = self._request("GET", path, operation, params=params)
        assert body is not None
        return body

    def create_table(
        self, name: str, database_schema: str, columns: Sequence[Mapping[str, str]]
    ) -> JsonObject:
        table = self._request(
            "POST",
            "tables",
            "Create table",
            statuses=(200, 201),
            payload={
                "name": name,
                "databaseSchema": database_schema,
                "columns": [dict(column) for column in columns],
            },
        )
        assert table is not None
        return table

    def _get_table_type(self) -> JsonObject:
        return self._get_object(
            "metadata/types/name/table",
            "Read table type",
            params={"fields": "customProperties"},
        )

    def _get_string_type_id(self) -> str:
        params = {"category": "field", "limit": "20"}
        cursors: set[str] = set()
        while True:
            page = self._get_object("metadata/types", "List field types", params=params)
            field_types = page.get("data")
            if not isinstance(field_types, list):
                raise OpenMetadataError("protocol", "Invalid field type list")
            string_type = self._find_named_object(field_types, "string")
            if string_type is not None:
                return self._entity_id(string_type)
            paging = page.get("paging")
            if not isinstance(paging, dict):
                raise OpenMetadataError("protocol", "Invalid field type pagination")
            cursor = paging.get("after")
            if cursor is None:
                raise OpenMetadataError("protocol", "String field type is missing")
            if not isinstance(cursor, str) or cursor == "" or cursor in cursors:
                raise OpenMetadataError("protocol", "Invalid field type cursor")
            cursors.add(cursor)
            params["after"] = cursor

    @staticmethod
    def _find_named_object(items: list[Any], name: str) -> JsonObject | None:
        match = None
        for item in items:
            if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                raise OpenMetadataError(
                    "protocol", "Invalid named object in OpenMetadata response"
                )
            if item["name"] == name:
                if match is not None:
                    raise OpenMetadataError(
                        "protocol", "Duplicate name in OpenMetadata response"
                    )
                match = item
        return match

    @staticmethod
    def _entity_id(entity: JsonObject) -> str:
        entity_id = entity.get("id")
        if not isinstance(entity_id, str) or entity_id.strip() == "":
            raise OpenMetadataError("protocol", "Missing OpenMetadata entity ID")
        return entity_id

    @classmethod
    def _find_table_property(
        cls, table_type: JsonObject, name: str
    ) -> JsonObject | None:
        properties = table_type.get("customProperties")
        if properties is None:
            return None
        if not isinstance(properties, list):
            raise OpenMetadataError("protocol", "Invalid table property definitions")
        return cls._find_named_object(properties, name)

    def _require_string_property(self, definition: JsonObject) -> None:
        property_type = definition.get("propertyType")
        if not isinstance(property_type, dict):
            raise OpenMetadataError("protocol", "Missing custom property type")
        type_name = property_type.get("name")
        if type_name is not None:
            is_string = type_name == "string"
        else:
            is_string = self._entity_id(property_type) == self._get_string_type_id()
        if not is_string:
            raise OpenMetadataError(
                "validation", "Custom property must have string type"
            )

    def ensure_table_string_property(
        self, name: str, description: str
    ) -> JsonObject | None:
        if not isinstance(name, str) or name.strip() == "":
            raise OpenMetadataError("validation", "Custom property name is required")
        table_type = self._get_table_type()
        definition = self._find_table_property(table_type, name)
        if definition is not None:
            self._require_string_property(definition)
            return table_type
        return self._request(
            "PUT",
            f"metadata/types/{_path_segment(self._entity_id(table_type))}",
            "Register string property",
            statuses=(200, 201, 204),
            payload={
                "name": name,
                "description": description,
                "propertyType": {"id": self._get_string_type_id(), "type": "type"},
            },
        )

    @staticmethod
    def _get_extension(table: JsonObject) -> JsonObject | None:
        extension = table.get("extension")
        if extension is not None and not isinstance(extension, dict):
            raise OpenMetadataError("protocol", "Invalid table extension")
        return extension

    def set_table_string_property(
        self, table_id: str, name: str, value: str
    ) -> JsonObject | None:
        if (
            not isinstance(name, str)
            or name.strip() == ""
            or not isinstance(value, str)
        ):
            raise OpenMetadataError(
                "validation", "Custom property requires a name and string value"
            )
        definition = self._find_table_property(self._get_table_type(), name)
        if definition is None:
            raise OpenMetadataError("validation", "Custom property is undefined")
        self._require_string_property(definition)
        table = self.get_table(table_id)
        extension = self._get_extension(table)
        if extension is None:
            # Whole-object initialization requires a new table and the sole demo writer.
            patch = {"op": "add", "path": "/extension", "value": {name: value}}
        else:
            if name in extension and extension[name] == value:
                return table
            escaped = name.replace("~", "~0").replace("/", "~1")
            patch = {
                "op": "replace" if name in extension else "add",
                "path": f"/extension/{escaped}",
                "value": value,
            }
        try:
            return self._request(
                "PATCH",
                f"tables/{_path_segment(table_id)}",
                "Set string property",
                statuses=(200, 204),
                payload=[patch],
                content_type="application/json-patch+json",
            )
        except OpenMetadataError as error:
            if error.kind != "conflict":
                raise
            latest = self.get_table(table_id)
            extension = self._get_extension(latest)
            if extension is not None and extension.get(name) == value:
                return latest
            raise

    @staticmethod
    def _normalize_join(observation: ObservedJoin) -> tuple[date, str]:
        for value in (
            observation.query_id,
            observation.source_table_id,
            observation.source_column,
            observation.target_table_id,
            observation.target_column_fqn,
        ):
            if not isinstance(value, str) or value.strip() == "":
                raise OpenMetadataError(
                    "validation", "Observed join requires complete identifiers"
                )
        if observation.source_table_id == observation.target_table_id:
            raise OpenMetadataError(
                "validation", "Observed join requires distinct tables"
            )
        completed_at = observation.completed_at
        if not isinstance(completed_at, datetime) or completed_at.utcoffset() is None:
            raise OpenMetadataError(
                "validation", "Observed join requires a timezone-aware completion"
            )
        event_date = completed_at.astimezone(UTC).date()
        today = datetime.now(UTC).date()
        if not today - timedelta(days=_JOIN_WINDOW_DAYS - 1) <= event_date <= today:
            raise OpenMetadataError(
                "validation", "Observed join is outside the UTC date window"
            )
        target_match = _FQN_PATTERN.fullmatch(observation.target_column_fqn)
        if target_match is None:
            raise OpenMetadataError(
                "validation", "Observed join requires a target column FQN"
            )
        return event_date, target_match[1].removeprefix('"').removesuffix('"')

    def _check_demo_scope(
        self, scope: DemoJoinScope | None, observation: ObservedJoin, target_column: str
    ) -> None:
        if (
            scope is None
            or not scope.enabled
            or scope.retired
            or scope.audience_id.strip() == ""
        ):
            raise OpenMetadataError(
                "forbidden", "Observed joins require an active demo audience"
            )
        try:
            scope_url = _parse_url(scope.origin)
        except OpenMetadataError:
            raise OpenMetadataError("forbidden", "Invalid demo origin") from None
        if scope_url.path != "/" or _url_origin(scope_url) != self._origin:
            raise OpenMetadataError(
                "forbidden", "Observed join does not target the demo origin"
            )
        for table_id, column in (
            (observation.source_table_id, observation.source_column),
            (observation.target_table_id, target_column),
        ):
            columns = scope.allowed_columns.get(table_id, ())
            if (
                scope.table_audiences.get(table_id) != scope.audience_id
                or isinstance(columns, str)
                or column not in columns
            ):
                raise OpenMetadataError(
                    "forbidden", "Observed join exceeds the demo audience scope"
                )

    @classmethod
    def _get_column_fqn(cls, table: JsonObject, table_id: str, name: str) -> str:
        table_fqn = table.get("fullyQualifiedName")
        columns = table.get("columns")
        if (
            cls._entity_id(table) != table_id
            or not isinstance(table_fqn, str)
            or table_fqn == ""
        ):
            raise OpenMetadataError(
                "protocol", "Invalid table identity in observed join"
            )
        if not isinstance(columns, list):
            raise OpenMetadataError(
                "protocol", "Missing table columns in observed join"
            )
        column = cls._find_named_object(columns, name)
        if column is None:
            raise OpenMetadataError(
                "validation", "Observed join column does not belong to the table"
            )
        column_fqn = column.get("fullyQualifiedName")
        if column_fqn is None:
            component = f'"{name}"' if "." in name else name
            return f"{table_fqn}.{component}"
        match = (
            _FQN_PATTERN.fullmatch(column_fqn) if isinstance(column_fqn, str) else None
        )
        if (
            match is None
            or column_fqn != f"{table_fqn}.{match[1]}"
            or match[1].removeprefix('"').removesuffix('"') != name
        ):
            raise OpenMetadataError("protocol", "Invalid column FQN in observed join")
        return column_fqn

    @staticmethod
    def _read_join_count(
        table: JsonObject, column: str, other_fqn: str, day: date
    ) -> int | None:
        joins = table.get("joins")
        if joins is None:
            return None
        if not isinstance(joins, dict):
            raise OpenMetadataError("protocol", "Invalid table joins")
        column_joins = joins.get("columnJoins")
        if column_joins is None:
            return None
        if not isinstance(column_joins, list):
            raise OpenMetadataError("protocol", "Invalid column joins")
        count = None
        for column_join in column_joins:
            if not isinstance(column_join, dict) or not isinstance(
                column_join.get("columnName"), str
            ):
                raise OpenMetadataError("protocol", "Invalid column join")
            if column_join["columnName"] != column:
                continue
            joined_with = column_join.get("joinedWith")
            if not isinstance(joined_with, list):
                raise OpenMetadataError("protocol", "Invalid joined columns")
            for joined_column in joined_with:
                if not isinstance(joined_column, dict) or not isinstance(
                    joined_column.get("fullyQualifiedName"), str
                ):
                    raise OpenMetadataError("protocol", "Invalid joined column")
                if joined_column["fullyQualifiedName"] != other_fqn:
                    continue
                join_count = joined_column.get("joinCount")
                if count is not None or type(join_count) is not int or join_count < 1:
                    raise OpenMetadataError("protocol", "Invalid observed join count")
                if joins.get("dayCount") == 1 and joins.get("startDate") not in (
                    None,
                    day.isoformat(),
                ):
                    raise OpenMetadataError(
                        "conflict", "Observed join date contradicts the query"
                    )
                count = join_count
        return count

    def publish_observed_join(
        self, observation: ObservedJoin, *, scope: DemoJoinScope | None = None
    ) -> JsonObject | None:
        day, target_column = self._normalize_join(observation)
        self._check_demo_scope(scope, observation, target_column)
        with self._join_lock:
            return self._publish_demo_join(observation, target_column, day)

    def _publish_demo_join(
        self, observation: ObservedJoin, target_column: str, day: date
    ) -> JsonObject | None:
        source_id = observation.source_table_id
        target_id = observation.target_table_id
        source_column = observation.source_column
        target_fqn = observation.target_column_fqn
        query_id = observation.query_id
        identity = source_id, source_column, target_fqn, day
        bucket = frozenset(((source_id, source_column), (target_id, target_column)))
        previous = self._join_attempts.get(query_id)
        owner = self._join_buckets.get(bucket)
        if owner not in (None, query_id) or (
            previous is not None and (previous != identity or owner != query_id)
        ):
            raise OpenMetadataError(
                "conflict", "Observed join identity requires reconciliation"
            )
        try:
            source_table, source_count, target_count = self._read_pair(
                observation, target_column, day
            )
        except OpenMetadataError:
            if previous is not None:
                raise OpenMetadataError(
                    "conflict", "Observed join requires reconciliation", ambiguous=True
                ) from None
            raise
        if previous is not None:
            if source_count == 1 and target_count in (None, 1):
                return source_table
            raise OpenMetadataError(
                "conflict", "Observed join requires reconciliation", ambiguous=True
            )
        if source_count is not None or target_count is not None:
            raise OpenMetadataError(
                "conflict", "Observed join pair already has a count"
            )

        self._join_attempts[query_id] = identity
        self._join_buckets[bucket] = query_id
        try:
            self._request(
                "PUT",
                f"tables/{_path_segment(source_id)}/joins",
                "Publish observed join",
                statuses=(200, 204),
                payload={
                    "startDate": day.isoformat(),
                    "dayCount": 1,
                    "columnJoins": [
                        {
                            "columnName": source_column,
                            "joinedWith": [
                                {"fullyQualifiedName": target_fqn, "joinCount": 1}
                            ],
                        }
                    ],
                },
            )
        except OpenMetadataError as error:
            if not error.ambiguous:
                del self._join_attempts[query_id]
                del self._join_buckets[bucket]
            raise
        try:
            source_table, source_count, target_count = self._read_pair(
                observation, target_column, day
            )
        except OpenMetadataError as error:
            raise OpenMetadataError(
                error.kind,
                "Read back observed join",
                status_code=error.status_code,
                retry_after=error.retry_after,
                ambiguous=True,
            ) from None
        if source_count != 1 or target_count not in (None, 1):
            raise OpenMetadataError(
                "conflict", "Observed join write could not be confirmed", ambiguous=True
            )
        return source_table

    def _read_pair(
        self, observation: ObservedJoin, target_column: str, day: date
    ) -> tuple[JsonObject, int | None, int | None]:
        source_table = self.get_table(observation.source_table_id)
        target_table = self.get_table(observation.target_table_id)
        source_fqn = self._get_column_fqn(
            source_table, observation.source_table_id, observation.source_column
        )
        target_fqn = self._get_column_fqn(
            target_table, observation.target_table_id, target_column
        )
        if target_fqn != observation.target_column_fqn:
            raise OpenMetadataError(
                "validation", "Observed join target FQN does not match the table"
            )
        if source_fqn == target_fqn:
            raise OpenMetadataError(
                "protocol", "Observed join tables share a column FQN"
            )
        return (
            source_table,
            self._read_join_count(
                source_table, observation.source_column, target_fqn, day
            ),
            self._read_join_count(target_table, target_column, source_fqn, day),
        )
