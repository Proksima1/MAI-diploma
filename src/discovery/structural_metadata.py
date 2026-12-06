"""Version-pinned schema contracts shared by metadata preparation and L0."""

from dataclasses import dataclass
from typing import Annotated, Final, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

from discovery.contracts import TableIdentity, TableVersion


@dataclass(frozen=True)
class TablePin:
    identity: TableIdentity
    version: TableVersion


@dataclass(frozen=True)
class StructuralField:
    field_id: int
    name: str
    field_type: str
    doc: str | None = None

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or self.field_id <= 0:
            raise ValueError("field_id must be a positive integer")
        if not self.name.strip() or not self.field_type.strip():
            raise ValueError("field name and type must be nonblank")


@dataclass(frozen=True)
class TableMetadata:
    pin: TablePin
    namespace: tuple[str, ...]
    table_name: str
    description: str | None
    fields: tuple[StructuralField, ...]


type DomainRelation = Literal["intra_domain", "inter_domain"]
type SearchScope = Literal["all", "intra_domain", "inter_domain"]
type GroupLimit = Annotated[int, Field(strict=True, ge=1, le=100)]
type StructuralConfigVersion = Literal["l0-v1", "l0-v2"]

LEGACY_CONFIG_VERSION: Final = "l0-v1"
DEFAULT_CONFIG_VERSION: Final = "l0-v2"
DEFAULT_TOP_K = 2
SCOPE_FIELDS = frozenset({"search_scope", "top_k_intra", "top_k_inter"})


def domain_relation(source_domain: str, target_domain: str) -> DomainRelation:
    return "intra_domain" if source_domain == target_domain else "inter_domain"


class SearchOptions(BaseModel):
    top_k: Annotated[int, Field(strict=True, gt=0)] = DEFAULT_TOP_K
    search_scope: SearchScope = "all"
    top_k_intra: GroupLimit | None = None
    top_k_inter: GroupLimit | None = None

    def includes(self, relation: DomainRelation, *, legacy: bool = False) -> bool:
        scope = "inter_domain" if legacy else self.search_scope
        return scope == "all" or scope == relation

    def limit(self, relation: DomainRelation) -> int:
        override = self.top_k_intra if relation == "intra_domain" else self.top_k_inter
        return self.top_k if override is None else override

    def parameters(self, config_version: str) -> dict[str, int | str]:
        parameters: dict[str, int | str] = {"top_k": self.top_k}
        if config_version != LEGACY_CONFIG_VERSION:
            parameters.update(
                search_scope=self.search_scope,
                top_k_intra=self.limit("intra_domain"),
                top_k_inter=self.limit("inter_domain"),
            )
        return parameters


class StructuralJobPayload(SearchOptions):
    model_config = ConfigDict(extra="forbid")

    source: TablePin
    allowed: list[TablePin]
    domain_revision: Annotated[int, Field(strict=True, ge=0)]
    config_version: StructuralConfigVersion

    @model_validator(mode="after")
    def check_legacy_fields(self) -> Self:
        if self.config_version == LEGACY_CONFIG_VERSION:
            if "top_k" not in self.model_fields_set:
                raise ValueError("top_k is required for l0-v1")
            if self.model_fields_set & SCOPE_FIELDS:
                raise ValueError("search settings require l0-v2")
        return self

    @model_serializer(mode="wrap")
    def serialize_for_version(
        self, serialize: SerializerFunctionWrapHandler
    ) -> dict[str, object]:
        payload: dict[str, object] = serialize(self)
        if self.config_version == LEGACY_CONFIG_VERSION:
            for field in SCOPE_FIELDS:
                payload.pop(field, None)
        return payload
