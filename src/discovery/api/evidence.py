"""Whitelist the public evidence fields for L0 and L1."""

from datetime import UTC
from math import isfinite
from typing import Literal, cast
from uuid import UUID

from discovery.api.discovery_models import EvidenceView, FeatureValue, Side, SideView
from discovery.contracts import TableIdentity
from discovery.db.discovery_runs import DiscoveryRepository, RelationView
from discovery.db.jobs import JsonValue
from discovery.db.relations import Evidence, HypothesisRevision
from discovery.structural_metadata import (
    DEFAULT_CONFIG_VERSION,
    DomainRelation,
    SearchScope,
)

_L0_REASONS = frozenset(
    {
        "compatible_type",
        "normalized_name_match",
        "shared_name_token",
        "shared_description_token",
        "low_cardinality",
        "unknown_cardinality",
    }
)
_L0_LIMITATIONS = frozenset(
    {
        "structural_evidence_only",
        "no_value_scan",
        "restricted_to_pinned_inter_domain_scope",
        "restricted_to_pinned_scope",
        "blocked_by_informative_keys_and_compatible_types",
        "top_k_per_source_field",
        "top_k_per_source_field_and_domain_relation",
    }
)
_L1_LIMITATIONS = frozenset(
    {
        "metadata_only",
        "physical_data_files",
        "values_not_checked",
        "uniqueness_not_checked",
        "inclusion_not_checked",
        "intersection_not_checked",
    }
)
_L1_FLAGS = (
    "normalized_name_match",
    "shared_name",
    "shared_description",
    "exact_type",
    "range_missing",
    "source_null_missing",
    "target_null_missing",
)
_L1_REASON_FIELDS = (
    "source_range_reason",
    "target_range_reason",
    "source_null_reason",
    "target_null_reason",
)
_METRIC_REASONS = frozenset(
    {
        "missing_profile",
        "delete_files",
        "insufficient_coverage",
        "invalid_metric",
        "unsupported_type",
        "usable",
    }
)
_RANGE_STATES = frozenset({"compatible", "disjoint", "unknown"})
_CONTRIBUTIONS = (
    "base",
    "normalized_name_match",
    "shared_name",
    "shared_description",
    "exact_type",
    "range",
    "source_null",
    "target_null",
)


def _codes(values: JsonValue, permitted: frozenset[str]) -> list[str]:
    if not isinstance(values, list):
        return []
    return [value for value in values if isinstance(value, str) and value in permitted]


def _positive_integer(value: JsonValue) -> int | None:
    return value if type(value) is int and value > 0 else None


def _config_version(
    revision: HypothesisRevision, structural_revision: HypothesisRevision | None
) -> str | None:
    for publication in (revision, structural_revision):
        if publication is not None and publication.run is not None:
            value = publication.run.parameters.get("config_version")
            if isinstance(value, str):
                return value
    return None


def _source_side(
    view: RelationView, structural: Evidence | None, source: TableIdentity | None
) -> Side | None:
    if structural is not None:
        identity = structural.payload.get("source_identity")
        field_id = structural.payload.get("source_field_id")
        if type(field_id) is int:
            for label, side in (("left", view.left), ("right", view.right)):
                if (
                    field_id == side.field_id
                    and identity == side.pin.identity.model_dump(mode="json")
                ):
                    return "left" if label == "left" else "right"
    if source == view.left.pin.identity and source != view.right.pin.identity:
        return "left"
    if source == view.right.pin.identity and source != view.left.pin.identity:
        return "right"
    return None


def _features(item: Evidence) -> dict[str, FeatureValue]:
    raw = item.payload.get("features")
    if not isinstance(raw, dict):
        return {}
    if item.kind == "structural":
        features: dict[str, FeatureValue] = {
            key: value
            for key in ("normalized_name_match", "exact_type")
            if isinstance(value := raw.get(key), bool)
        }
        for feature, tokens in (
            ("shared_name", "shared_name_tokens"),
            ("shared_description", "shared_description_tokens"),
        ):
            value = raw.get(tokens)
            if isinstance(value, list):
                features[feature] = bool(value)
        return features

    features = {
        key: value for key in _L1_FLAGS if isinstance(value := raw.get(key), bool)
    }
    for key in _L1_REASON_FIELDS:
        if isinstance(value := raw.get(key), str) and value in _METRIC_REASONS:
            features[key] = value
    if isinstance(state := raw.get("range_state"), str) and state in _RANGE_STATES:
        features["range_state"] = state
    return features


def _contributions(item: Evidence) -> dict[str, float]:
    raw = item.payload.get("contributions")
    if item.kind != "metadata_l1" or not isinstance(raw, dict):
        return {}
    return {
        key: float(value)
        for key in _CONTRIBUTIONS
        if isinstance(value := raw.get(key), (int, float))
        and not isinstance(value, bool)
        and -1 <= value <= 1
        and isfinite(value)
    }


class EvidenceHistory:
    def __init__(self, repository: DiscoveryRepository, relation_id: UUID) -> None:
        self._repository = repository
        self._revisions, self._views, self.items = repository.history(relation_id)
        self._structural_by_operation = {
            revision.operation_id: item
            for item in self.items
            if (revision := self._revisions.get(item.revision)) is not None
            and revision.run is not None
            and revision.run.method == "structural_l0"
            and item.kind == "structural"
        }
        self._sources: dict[UUID, TableIdentity | None] = {}

    def project(self, item: Evidence) -> EvidenceView | None:
        view = self._views.get(item.revision)
        if view is None or view.revision.run is None:
            return None
        revision, run = view.revision, view.revision.run
        structural: Evidence | None
        kind: Literal["structural", "metadata_l1"]
        method: Literal["structural_l0", "metadata_l1"]
        if item.kind == "structural" and run.method == "structural_l0":
            kind, method = "structural", "structural_l0"
            structural = item
            reasons = _codes(item.payload.get("reasons"), _L0_REASONS)
            limitations = _codes(run.limitations, _L0_LIMITATIONS)
        elif item.kind == "metadata_l1" and run.method == "metadata_l1":
            kind, method = "metadata_l1", "metadata_l1"
            structural = (
                self._structural_by_operation.get(run.job_id) if run.job_id else None
            )
            reasons = []
            limitations = _codes(run.limitations, _L1_LIMITATIONS)
        else:
            return None

        source_side = _source_side(view, structural, None)
        if source_side is None and run.job_id is not None:
            if run.job_id not in self._sources:
                self._sources[run.job_id] = self._repository.job_source(run.job_id)
            source_side = _source_side(view, None, self._sources[run.job_id])
        structural_revision = (
            self._revisions.get(structural.revision) if structural else None
        )
        config_version = _config_version(revision, structural_revision)
        settings = run.parameters if config_version == DEFAULT_CONFIG_VERSION else {}
        search_scope = settings.get("search_scope")
        domain_relation = (
            item.payload.get("domain_relation")
            if config_version == DEFAULT_CONFIG_VERSION
            else None
        )
        return EvidenceView(
            id=item.id,
            revision=item.revision,
            kind=kind,
            method=method,
            created_at=item.created_at.astimezone(UTC),
            scope=revision.scope,
            verification_level=revision.verification_level,
            score=revision.score,
            domain_config_revision=revision.domain_config_revision,
            config_version=config_version,
            search_scope=(
                cast(SearchScope, search_scope)
                if search_scope in ("all", "intra_domain", "inter_domain")
                else None
            ),
            top_k=_positive_integer(settings.get("top_k")),
            top_k_intra=_positive_integer(settings.get("top_k_intra")),
            top_k_inter=_positive_integer(settings.get("top_k_inter")),
            domain_relation=(
                cast(DomainRelation, domain_relation)
                if domain_relation in ("intra_domain", "inter_domain")
                else None
            ),
            model_version=revision.model_version,
            feature_schema_version=revision.feature_schema_version,
            left=SideView.from_side(view.left),
            right=SideView.from_side(view.right),
            source_side=source_side,
            reasons=reasons,
            limitations=limitations,
            features=_features(item),
            contributions=_contributions(item),
        )
