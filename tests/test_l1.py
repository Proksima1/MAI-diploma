"""Check the explainable score against physical Iceberg metrics."""

from importlib import import_module
from typing import Any
from uuid import UUID

import pytest

from discovery.contracts import TableIdentity, TableVersion
from discovery.db.jobs import JsonValue
from discovery.l0 import JsonObject, StructuralMatch, _Field, _match, _Profile
from discovery.structural_metadata import StructuralField, TablePin


def _match_columns(
    source_type: str = "long", target_type: str = "long"
) -> StructuralMatch:
    def field(number: int, field_type: str) -> _Field:
        return _Field(
            TablePin(
                TableIdentity(catalog_id="lake", table_uuid=UUID(int=number)),
                TableVersion(
                    metadata_location=f"s3://warehouse/{number}.metadata.json",
                    schema_id=0,
                    partition_spec_id=0,
                    snapshot_id=number,
                    ref="main",
                ),
            ),
            f"domain-{number}",
            StructuralField(1, "customer_id", field_type),
            field_type,
            ("customer", "id"),
            frozenset({"customer"}),
            frozenset(),
            _Profile(),
        )

    return _match(field(1, source_type), field(2, target_type), ())


def _metric(
    value: JsonValue,
    *,
    quality: str = "exact",
    covered: JsonValue = 2,
    applicable: JsonValue = 2,
    scope: str = "physical_data_files",
) -> JsonObject:
    return {
        "value": value,
        "quality": quality,
        "scope": scope,
        "covered_files": covered,
        "applicable_files": applicable,
    }


def _metrics(lower: int = 1001, upper: int = 2002) -> JsonObject:
    return {
        "lower_bounds": _metric(lower, quality="conservative"),
        "upper_bounds": _metric(upper),
        "value_counts": _metric(4),
        "null_value_counts": _metric(0),
    }


def _score(
    match: StructuralMatch,
    source: JsonObject | None,
    target: JsonObject | None,
    *,
    files: int = 2,
    deletes: bool = False,
) -> Any:
    return import_module("discovery.l1").score_match(
        match,
        source_metrics=source,
        target_metrics=target,
        source_data_files=files,
        target_data_files=2,
        source_has_deletes=deletes,
        target_has_deletes=False,
    )


@pytest.mark.parametrize(
    ("target_bounds", "state", "contribution", "score"),
    [
        ((1500, 3003), "compatible", 0.15, 0.90),
        ((2002, 3003), "compatible", 0.15, 0.90),
        ((2003, 3003), "disjoint", -0.15, 0.60),
    ],
    ids=["overlap", "touching", "disjoint"],
)
def test_score_applies_soft_range_contribution(
    target_bounds: tuple[int, int], state: str, contribution: float, score: float
) -> None:
    match = _match_columns()
    source, target = _metrics(), _metrics(*target_bounds)

    result = _score(match, source, target)

    assert result.score == score
    assert 0.0 <= result.score <= 1.0
    assert result == _score(match, source, target)
    assert result.features["range_state"] == state
    assert result.features["range_missing"] is False
    assert result.features["source_range_reason"] == "usable"
    assert result.features["target_range_reason"] == "usable"
    assert result.contributions == {
        "base": 0.25,
        "normalized_name_match": 0.20,
        "shared_name": 0.10,
        "shared_description": 0.0,
        "exact_type": 0.10,
        "range": contribution,
        "source_null": 0.05,
        "target_null": 0.05,
    }
    assert result.limitations
    for private_value in (1001, 2002, *target_bounds):
        assert str(private_value) not in repr(result)


def test_score_compares_int_and_long() -> None:
    result = _score(_match_columns("int", "long"), _metrics(), _metrics())

    assert result.features["range_state"] == "compatible"
    assert result.features["exact_type"] is False
    assert result.score == 0.8


@pytest.mark.parametrize(
    ("source_type", "metrics", "files", "deletes", "reason"),
    [
        ("long", None, 2, True, "missing_profile"),
        ("long", {}, 2, False, "invalid_metric"),
        (
            "long",
            _metrics() | {"lower_bounds": _metric(1001, covered=1)},
            2,
            False,
            "insufficient_coverage",
        ),
        ("long", _metrics(), 3, False, "insufficient_coverage"),
        ("long", _metrics(), 0, False, "insufficient_coverage"),
        ("long", _metrics(), 2, True, "delete_files"),
        ("long", _metrics(3003, 1001), 2, False, "invalid_metric"),
        (
            "long",
            _metrics() | {"upper_bounds": _metric(True)},
            2,
            False,
            "invalid_metric",
        ),
        (
            "long",
            _metrics() | {"upper_bounds": _metric("2002")},
            2,
            False,
            "invalid_metric",
        ),
        ("int", _metrics(1001, 2**31), 2, False, "invalid_metric"),
        ("long", _metrics(1001, 2**63), 2, False, "invalid_metric"),
        (
            "long",
            _metrics() | {"upper_bounds": _metric(2002, scope="live_snapshot")},
            2,
            False,
            "invalid_metric",
        ),
        (
            "string",
            _metrics() | {"lower_bounds": _metric("cust", quality="conservative")},
            2,
            False,
            "unsupported_type",
        ),
    ],
    ids=[
        "missing-profile",
        "missing-bounds",
        "partial-coverage",
        "profile-omits-files",
        "empty-snapshot",
        "deletes",
        "inverted",
        "bool",
        "string-value",
        "int-overflow",
        "long-overflow",
        "live-scope",
        "possibly-truncated-string",
    ],
)
def test_score_keeps_unusable_ranges_neutral(
    source_type: str, metrics: JsonObject | None, files: int, deletes: bool, reason: str
) -> None:
    match = _match_columns(source_type, source_type)

    result = _score(match, metrics, _metrics(), files=files, deletes=deletes)

    assert result.features["range_state"] == "unknown"
    assert result.features["range_missing"] is True
    assert result.features["source_range_reason"] == reason
    assert result.features["source_data_files"] == files
    assert result.features["source_has_deletes"] is deletes
    assert result.contributions["range"] == 0.0


@pytest.mark.parametrize(
    ("counts", "fraction", "contribution"),
    [
        ({"value_counts": _metric(0), "null_value_counts": _metric(0)}, None, 0.0),
        ({"value_counts": _metric(4)}, None, 0.0),
        ({"value_counts": _metric(4), "null_value_counts": _metric(5)}, None, 0.0),
        ({"value_counts": _metric(4), "null_value_counts": _metric(-1)}, None, 0.0),
        ({"value_counts": _metric(4), "null_value_counts": _metric(False)}, None, 0.0),
        (
            {"value_counts": _metric(4), "null_value_counts": _metric(1, covered=1)},
            None,
            0.0,
        ),
        (
            {
                "value_counts": _metric(4),
                "null_value_counts": _metric(0, quality="conservative"),
            },
            None,
            0.0,
        ),
        ({"value_counts": _metric(4), "null_value_counts": _metric(4)}, 1.0, 0.0),
        ({"value_counts": _metric(4), "null_value_counts": _metric(1)}, 0.25, 0.0375),
        ({"value_counts": _metric(4), "null_value_counts": _metric(0)}, 0.0, 0.05),
    ],
    ids=[
        "zero-count",
        "missing-nulls",
        "excess-nulls",
        "negative-nulls",
        "bool-nulls",
        "partial-coverage",
        "inexact",
        "all-null",
        "some-null",
        "no-null",
    ],
)
def test_score_distinguishes_known_null_fraction_from_unknown(
    counts: JsonObject, fraction: float | None, contribution: float
) -> None:
    source = {"lower_bounds": _metric(1001), "upper_bounds": _metric(2002)} | counts
    target = _metrics()

    result = _score(_match_columns(), source, target)

    assert result.features["source_null_fraction"] == fraction
    assert result.features["source_null_missing"] is (fraction is None)
    assert result.contributions["source_null"] == pytest.approx(contribution)
    assert result.features["target_null_fraction"] == 0.0
    assert result.features["target_null_missing"] is False
