"""Data contracts for versioned domain configuration."""

from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field


def _validate_identifier(identifier: str) -> str:
    if identifier.strip() == "" or "\x00" in identifier:
        raise ValueError("Identifier must contain non-whitespace text without NUL")
    return identifier


DomainIdentifier = Annotated[
    str, Field(strict=True), AfterValidator(_validate_identifier)
]
RevisionNumber = Annotated[int, Field(strict=True, ge=0)]
NamespaceIdentity = tuple[str, tuple[str, ...]]
PairClassification = Literal["unknown", "intra_domain", "inter_domain"]


class NamespaceKey(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    catalog_id: DomainIdentifier
    namespace: Annotated[tuple[DomainIdentifier, ...], Field(min_length=1)]

    @property
    def identity(self) -> NamespaceIdentity:
        return self.catalog_id, self.namespace


class NamespaceMapping(NamespaceKey):
    domain_id: DomainIdentifier


class DomainConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    domains: list[DomainIdentifier]
    mappings: list[NamespaceMapping]
    scope: list[NamespaceKey]


class DomainSnapshot(DomainConfig):
    revision: RevisionNumber


class DomainClassification(BaseModel):
    revision: RevisionNumber
    left_domain_id: str | None
    right_domain_id: str | None
    classification: PairClassification
    in_scope: bool
