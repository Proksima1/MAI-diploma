import json
from enum import StrEnum
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel, TypeAdapter, ValidationError

from discovery.contracts import (
    CatalogId,
    ColumnIdentity,
    Freshness,
    QueryVersionPair,
    RelationState,
    RelationType,
    ReviewState,
    Scope,
    TableIdentity,
    TableVersion,
    ValidationVersionPair,
    VerificationState,
)

TABLE_UUID = UUID("6e1bd918-d41f-4698-909a-21b445fafb57")
OTHER_TABLE_UUID = UUID("c798b8bf-ad81-43fc-a077-2989b87b2bc9")
CATALOG_ID = "research.catalog/primary"
FIELD_ID = 4
LEFT_SNAPSHOT = 806_324_000_221
RIGHT_SNAPSHOT = 41
BASE_VERSION = {
    "metadata_location": "s3://lake/measurements/metadata/00000.metadata.json",
    "schema_id": 0,
    "partition_spec_id": 0,
    "ref": "main",
    "snapshot_id": LEFT_SNAPSHOT,
}
BASE_STATE = {
    "verification_state": "supported",
    "freshness": "fresh",
    "review_state": "unreviewed",
}


class RelationDescriptor(BaseModel):
    relation_type: RelationType
    scope: Scope


def assert_error_path(
    model: type[BaseModel],
    payload: dict[str, Any],
    expected_path: tuple[str, ...],
    evidence: Any,
) -> None:
    with pytest.raises(ValidationError) as failure:
        model.model_validate(payload)

    paths = [list(error["loc"]) for error in failure.value.errors()]
    expected = [list(expected_path)]
    evidence.check(
        f"{model.__name__} rejects invalid {'.'.join(expected_path)}", expected, paths
    )
    assert paths == expected


class TestCatalogId:
    def test_catalog_id_serializes_as_a_string(self, evidence: Any) -> None:
        catalog_id = TypeAdapter(CatalogId)

        validated = catalog_id.validate_json(json.dumps(CATALOG_ID))
        actual = json.loads(catalog_id.dump_json(validated))

        evidence.check("catalog ID round trip", CATALOG_ID, actual)
        assert actual == CATALOG_ID


class TestAssetIdentity:
    def test_rename_preserves_stable_lookup_keys(self, evidence: Any) -> None:
        original_name = "analytics.measurements"
        renamed_name = "archive.readings"
        table_data = {"catalog_id": CATALOG_ID, "table_uuid": TABLE_UUID}
        column_data = {"table_uuid": TABLE_UUID, "field_id": FIELD_ID}
        table = TableIdentity.model_validate(table_data)
        column = ColumnIdentity.model_validate(column_data)
        display_names = {table: original_name, column: f"{original_name}.value"}

        display_names[table] = renamed_name
        display_names[column] = f"{renamed_name}.reading"
        renamed_table = TableIdentity.model_validate(table_data)
        renamed_column = ColumnIdentity.model_validate(column_data)
        other_catalog = TableIdentity.model_validate(
            table_data | {"catalog_id": "research.catalog/secondary"}
        )
        different_table = ColumnIdentity.model_validate(
            column_data | {"table_uuid": OTHER_TABLE_UUID}
        )

        assert renamed_table == table
        assert renamed_column == column
        actual = {
            "table_fqn": display_names[renamed_table],
            "column_fqn": display_names[renamed_column],
            "different_catalog": other_catalog != table,
            "column_on_different_table": different_table != column,
        }
        expected = {
            "table_fqn": renamed_name,
            "column_fqn": f"{renamed_name}.reading",
            "different_catalog": True,
            "column_on_different_table": True,
        }
        evidence.check("rename preserves identity and key lookup", expected, actual)
        assert actual == expected
        table_json = json.loads(table.model_dump_json())
        column_json = json.loads(column.model_dump_json())
        assert table_json == {"catalog_id": CATALOG_ID, "table_uuid": str(TABLE_UUID)}
        assert column_json == {"table_uuid": str(TABLE_UUID), "field_id": FIELD_ID}
        assert TableIdentity.model_validate_json(table.model_dump_json()) == table
        assert ColumnIdentity.model_validate_json(column.model_dump_json()) == column
        evidence.record(fixture_identities={"table": table_json, "column": column_json})

    def test_drop_and_readd_changes_column_identity(self, evidence: Any) -> None:
        display_name = "analytics.measurements.value"
        old_column = ColumnIdentity(table_uuid=TABLE_UUID, field_id=FIELD_ID)
        display_names = {old_column: display_name}

        new_column = ColumnIdentity(table_uuid=TABLE_UUID, field_id=FIELD_ID + 1)
        display_names[new_column] = display_name

        actual = {
            "distinct_columns": len(display_names),
            "same_name": len(set(display_names.values())) == 1,
        }
        expected = {"distinct_columns": 2, "same_name": True}
        evidence.check(
            "re-added column keeps its name and gets a new identity", expected, actual
        )
        assert actual == expected

    @pytest.mark.parametrize(
        ("model", "payload", "field"),
        [
            (
                TableIdentity,
                {"catalog_id": CATALOG_ID, "table_uuid": "invalid"},
                "table_uuid",
            ),
            (
                ColumnIdentity,
                {"table_uuid": "invalid", "field_id": FIELD_ID},
                "table_uuid",
            ),
            (TableIdentity, {"catalog_id": "", "table_uuid": TABLE_UUID}, "catalog_id"),
            (
                TableIdentity,
                {"catalog_id": "  \t", "table_uuid": TABLE_UUID},
                "catalog_id",
            ),
        ],
    )
    def test_identity_reports_invalid_field(
        self, model: type[BaseModel], payload: dict[str, Any], field: str, evidence: Any
    ) -> None:
        assert_error_path(model, payload, (field,), evidence)

    @pytest.mark.parametrize("field_id", [0, -1, True, 4.0, "4"])
    def test_column_identity_rejects_invalid_field_id(
        self, field_id: object, evidence: Any
    ) -> None:
        assert_error_path(
            ColumnIdentity,
            {"table_uuid": TABLE_UUID, "field_id": field_id},
            ("field_id",),
            evidence,
        )


@pytest.mark.parametrize(
    ("model", "payload", "field", "replacement"),
    [
        (
            TableIdentity,
            {"catalog_id": CATALOG_ID, "table_uuid": TABLE_UUID},
            "table_uuid",
            OTHER_TABLE_UUID,
        ),
        (
            ColumnIdentity,
            {"table_uuid": TABLE_UUID, "field_id": FIELD_ID},
            "field_id",
            FIELD_ID + 1,
        ),
        (TableVersion, BASE_VERSION, "snapshot_id", RIGHT_SNAPSHOT),
        (QueryVersionPair, {}, "left_snapshot_id", LEFT_SNAPSHOT),
    ],
)
def test_identity_and_version_fields_are_immutable(
    model: type[BaseModel],
    payload: dict[str, Any],
    field: str,
    replacement: object,
    evidence: Any,
) -> None:
    instance = model.model_validate(payload)
    original = instance.model_dump(mode="json")

    with pytest.raises((AttributeError, TypeError, ValidationError)):
        setattr(instance, field, replacement)

    actual = instance.model_dump(mode="json")
    evidence.check(
        f"{model.__name__} preserves the original value after rejected assignment",
        original,
        actual,
    )
    assert actual == original


class TestTableVersion:
    @pytest.mark.parametrize(
        "snapshot_id", [LEFT_SNAPSHOT, None], ids=["populated", "empty"]
    )
    def test_version_round_trips_all_json_fields(
        self, snapshot_id: int | None, evidence: Any
    ) -> None:
        expected = BASE_VERSION | {"snapshot_id": snapshot_id}
        original = TableVersion.model_validate(expected)

        serialized = original.model_dump_json()
        restored = TableVersion.model_validate_json(serialized)

        actual = json.loads(serialized)
        evidence.check(
            f"table version snapshot {snapshot_id!r} round trip", expected, actual
        )
        assert actual == expected
        assert restored == original
        assert type(actual["schema_id"]) is int
        assert type(actual["partition_spec_id"]) is int
        assert type(actual["snapshot_id"]) is type(snapshot_id)

    @pytest.mark.parametrize(
        "changes",
        [
            {
                "metadata_location": "s3://lake/measurements/metadata/00001.metadata.json",
                "schema_id": 1,
            },
            {
                "metadata_location": "s3://lake/measurements/metadata/00002.metadata.json"
            },
            {"schema_id": 2},
            {"ref": "audit"},
            {"partition_spec_id": 1},
            {"snapshot_id": RIGHT_SNAPSHOT},
        ],
    )
    def test_version_equality_includes_all_fields(
        self, changes: dict[str, Any], evidence: Any
    ) -> None:
        original = TableVersion.model_validate(BASE_VERSION)

        modified = TableVersion.model_validate(BASE_VERSION | changes)

        actual = {
            "equal_versions": modified == original,
            "snapshot_id": modified.snapshot_id,
        }
        expected = {
            "equal_versions": False,
            "snapshot_id": changes.get("snapshot_id", LEFT_SNAPSHOT),
        }
        evidence.check(
            f"version equality detects changes to {', '.join(changes)}",
            expected,
            actual,
        )
        assert actual == expected

    @pytest.mark.parametrize("field", sorted(BASE_VERSION))
    def test_version_requires_each_field(self, field: str, evidence: Any) -> None:
        incomplete = BASE_VERSION.copy()
        del incomplete[field]

        assert_error_path(TableVersion, incomplete, (field,), evidence)

    @pytest.mark.parametrize("field", ["metadata_location", "ref"])
    @pytest.mark.parametrize("value", ["", " \t"])
    def test_version_rejects_blank_strings(
        self, field: str, value: str, evidence: Any
    ) -> None:
        assert_error_path(
            TableVersion, BASE_VERSION | {field: value}, (field,), evidence
        )

    @pytest.mark.parametrize("field", ["schema_id", "partition_spec_id", "snapshot_id"])
    @pytest.mark.parametrize("value", [True, 1.0, "1"])
    def test_version_rejects_noninteger_ids(
        self, field: str, value: object, evidence: Any
    ) -> None:
        assert_error_path(
            TableVersion, BASE_VERSION | {field: value}, (field,), evidence
        )


@pytest.fixture
def validation_versions() -> dict[str, dict[str, Any]]:
    return {
        "left": BASE_VERSION.copy(),
        "right": BASE_VERSION
        | {
            "metadata_location": "s3://lake/reference/metadata/00003.metadata.json",
            "schema_id": 3,
            "snapshot_id": RIGHT_SNAPSHOT,
        },
    }


class TestValidationVersionPair:
    def test_validation_pair_round_trips_with_orientation(
        self, validation_versions: dict[str, dict[str, Any]], evidence: Any
    ) -> None:
        pair = ValidationVersionPair.model_validate(validation_versions)

        serialized = pair.model_dump_json()
        restored = ValidationVersionPair.model_validate_json(serialized)
        swapped = ValidationVersionPair.model_validate(
            {"left": validation_versions["right"], "right": validation_versions["left"]}
        )

        actual = json.loads(serialized)
        evidence.check(
            "validation pair round trip preserves left and right",
            validation_versions,
            actual,
        )
        assert actual == validation_versions
        assert restored == pair
        assert swapped != pair
        evidence.record(
            json_examples={
                "validation_pair": actual,
                "empty_table": json.loads(
                    TableVersion.model_validate(
                        BASE_VERSION | {"snapshot_id": None}
                    ).model_dump_json()
                ),
            },
            snapshot_ids={
                "left": restored.left.snapshot_id,
                "right": restored.right.snapshot_id,
            },
        )

    @pytest.mark.parametrize("side", ["left", "right"])
    def test_validation_pair_requires_each_side(
        self, side: str, validation_versions: dict[str, dict[str, Any]], evidence: Any
    ) -> None:
        del validation_versions[side]

        assert_error_path(ValidationVersionPair, validation_versions, (side,), evidence)

    @pytest.mark.parametrize("side", ["left", "right"])
    def test_validation_pair_requires_each_snapshot(
        self, side: str, validation_versions: dict[str, dict[str, Any]], evidence: Any
    ) -> None:
        del validation_versions[side]["snapshot_id"]

        assert_error_path(
            ValidationVersionPair, validation_versions, (side, "snapshot_id"), evidence
        )

    @pytest.mark.parametrize("side", ["left", "right"])
    @pytest.mark.parametrize("snapshot_id", [None, True, 1.0, "1"])
    def test_validation_pair_rejects_invalid_snapshots(
        self,
        side: str,
        snapshot_id: object,
        validation_versions: dict[str, dict[str, Any]],
        evidence: Any,
    ) -> None:
        validation_versions[side]["snapshot_id"] = snapshot_id

        assert_error_path(
            ValidationVersionPair, validation_versions, (side, "snapshot_id"), evidence
        )


class TestQueryVersionPair:
    @pytest.mark.parametrize(
        ("left", "right"), [(None, None), (LEFT_SNAPSHOT, None), (None, RIGHT_SNAPSHOT)]
    )
    def test_unknown_query_snapshots_round_trip_as_null(
        self, left: int | None, right: int | None, evidence: Any
    ) -> None:
        expected = {"left_snapshot_id": left, "right_snapshot_id": right}
        original = QueryVersionPair.model_validate_json(json.dumps(expected))

        actual = json.loads(original.model_dump_json())

        evidence.check(f"query pair round trip {left!r}, {right!r}", expected, actual)
        assert actual == expected
        assert QueryVersionPair.model_validate(actual) == original

    def test_omitted_query_snapshots_default_to_null(self, evidence: Any) -> None:
        expected = {"left_snapshot_id": None, "right_snapshot_id": None}

        actual = json.loads(
            QueryVersionPair.model_validate_json("{}").model_dump_json()
        )

        evidence.check("omitted query snapshots serialize as null", expected, actual)
        assert actual == expected

    @pytest.mark.parametrize("field", ["left_snapshot_id", "right_snapshot_id"])
    @pytest.mark.parametrize("value", [True, 1.0, "1"])
    def test_query_pair_rejects_noninteger_snapshots(
        self, field: str, value: object, evidence: Any
    ) -> None:
        assert_error_path(QueryVersionPair, {field: value}, (field,), evidence)


class TestRelationState:
    @pytest.mark.parametrize(
        ("enum_class", "values"),
        [
            (
                RelationType,
                {"join_candidate", "inclusion_dependency", "foreign_key_candidate"},
            ),
            (Scope, {"metadata", "sample", "full"}),
            (
                VerificationState,
                {"proposed", "validating", "supported", "refuted", "inconclusive"},
            ),
            (Freshness, {"fresh", "stale", "orphaned"}),
            (ReviewState, {"unreviewed", "approved", "rejected"}),
        ],
    )
    def test_string_enums_have_the_public_values(
        self, enum_class: type[StrEnum], values: set[str], evidence: Any
    ) -> None:
        assert issubclass(enum_class, StrEnum)
        actual = sorted(member.value for member in enum_class)
        expected = sorted(values)
        evidence.check(f"{enum_class.__name__} string values", expected, actual)
        assert actual == expected

    @pytest.mark.parametrize(
        ("relation_type", "scope"),
        [
            ("join_candidate", "metadata"),
            ("inclusion_dependency", "sample"),
            ("foreign_key_candidate", "full"),
        ],
    )
    def test_relation_type_and_scope_round_trip(
        self, relation_type: str, scope: str, evidence: Any
    ) -> None:
        expected = {"relation_type": relation_type, "scope": scope}

        descriptor = RelationDescriptor.model_validate_json(json.dumps(expected))

        actual = json.loads(descriptor.model_dump_json())
        evidence.check(f"relation descriptor for {relation_type}", expected, actual)
        assert actual == expected

    def test_unknown_relation_type_reports_field(self, evidence: Any) -> None:
        assert_error_path(
            RelationDescriptor,
            {"relation_type": "unknown", "scope": "full"},
            ("relation_type",),
            evidence,
        )

    @pytest.mark.parametrize(
        ("original_changes", "change"),
        [
            ({}, {"verification_state": "refuted"}),
            ({"review_state": "approved"}, {"freshness": "stale"}),
            ({"freshness": "stale"}, {"review_state": "approved"}),
        ],
    )
    def test_state_dimensions_change_independently(
        self, original_changes: dict[str, str], change: dict[str, str], evidence: Any
    ) -> None:
        original_payload = BASE_STATE | original_changes
        original = RelationState.model_validate_json(json.dumps(original_payload))
        expected = original_payload | change

        modified = RelationState.model_validate(
            json.loads(original.model_dump_json()) | change
        )

        actual = json.loads(modified.model_dump_json())
        evidence.check(
            f"changing {next(iter(change))} preserves the other dimensions",
            expected,
            actual,
        )
        assert actual == expected
        assert json.loads(original.model_dump_json()) == original_payload

    @pytest.mark.parametrize("field", sorted(BASE_STATE))
    def test_state_requires_all_dimensions(self, field: str, evidence: Any) -> None:
        incomplete = BASE_STATE.copy()
        del incomplete[field]

        assert_error_path(RelationState, incomplete, (field,), evidence)
