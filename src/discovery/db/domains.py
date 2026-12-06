"""Transactional persistence for the domain registry."""

from contextlib import nullcontext

from sqlalchemy import insert, select, tuple_, update
from sqlalchemy.engine import Connection, Engine

from discovery.db.schema import (
    catalogs,
    domain_config_current,
    domain_config_revisions,
    domain_discovery_scope,
    domains,
    namespace_domain_mappings,
)
from discovery.domain_registry import (
    DomainClassification,
    DomainConfig,
    DomainSnapshot,
    NamespaceKey,
    NamespaceMapping,
    PairClassification,
)


class DomainRevisionConflictError(Exception):
    """The expected revision differs from the current revision."""


class DomainRevisionNotFoundError(Exception):
    """The requested historical revision does not exist."""


class InvalidDomainConfigError(ValueError):
    """The snapshot contains duplicate entries or unknown references."""


class DomainRegistryRepository:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def get_snapshot(
        self, revision: int | None = None, *, connection: Connection | None = None
    ) -> DomainSnapshot:
        with (
            self._engine.connect() if connection is None else nullcontext(connection)
        ) as active_connection:
            revision = self._resolve_revision(active_connection, revision)
            domain_ids = active_connection.scalars(
                select(domains.c.domain_id)
                .where(domains.c.revision == revision)
                .order_by(domains.c.position)
            ).all()
            mappings = active_connection.execute(
                select(
                    namespace_domain_mappings.c.catalog_id,
                    namespace_domain_mappings.c.namespace,
                    namespace_domain_mappings.c.domain_id,
                )
                .where(namespace_domain_mappings.c.revision == revision)
                .order_by(namespace_domain_mappings.c.position)
            )
            scope = active_connection.execute(
                select(
                    domain_discovery_scope.c.catalog_id,
                    domain_discovery_scope.c.namespace,
                )
                .where(domain_discovery_scope.c.revision == revision)
                .order_by(domain_discovery_scope.c.position)
            )
            return DomainSnapshot(
                revision=revision,
                domains=list(domain_ids),
                mappings=[
                    NamespaceMapping(
                        catalog_id=catalog_id,
                        namespace=tuple(namespace),
                        domain_id=domain_id,
                    )
                    for catalog_id, namespace, domain_id in mappings
                ],
                scope=[
                    NamespaceKey(catalog_id=catalog_id, namespace=tuple(namespace))
                    for catalog_id, namespace in scope
                ],
            )

    def classify(
        self, left: NamespaceKey, right: NamespaceKey, revision: int | None = None
    ) -> DomainClassification:
        namespace_pairs = [left.identity, right.identity]
        mappings = namespace_domain_mappings.c
        scope = domain_discovery_scope.c

        with self._engine.connect() as connection:
            revision = self._resolve_revision(connection, revision)
            domain_by_namespace = {
                (catalog_id, tuple(namespace)): domain_id
                for catalog_id, namespace, domain_id in connection.execute(
                    select(
                        mappings.catalog_id, mappings.namespace, mappings.domain_id
                    ).where(
                        mappings.revision == revision,
                        tuple_(mappings.catalog_id, mappings.namespace).in_(
                            namespace_pairs
                        ),
                    )
                )
            }
            scoped_namespaces = {
                (catalog_id, tuple(namespace))
                for catalog_id, namespace in connection.execute(
                    select(scope.catalog_id, scope.namespace).where(
                        scope.revision == revision,
                        tuple_(scope.catalog_id, scope.namespace).in_(namespace_pairs),
                    )
                )
            }

        left_domain_id = domain_by_namespace.get(left.identity)
        right_domain_id = domain_by_namespace.get(right.identity)
        classification: PairClassification
        if left_domain_id is None or right_domain_id is None:
            classification = "unknown"
        elif left_domain_id == right_domain_id:
            classification = "intra_domain"
        else:
            classification = "inter_domain"
        return DomainClassification(
            revision=revision,
            left_domain_id=left_domain_id,
            right_domain_id=right_domain_id,
            classification=classification,
            in_scope=left.identity in scoped_namespaces
            and right.identity in scoped_namespaces,
        )

    def publish(
        self, config: DomainConfig, *, expected_revision: int
    ) -> DomainSnapshot:
        with self._engine.begin() as connection:
            current_revision = connection.execute(
                select(domain_config_current.c.revision)
                .where(domain_config_current.c.singleton.is_(True))
                .with_for_update()
            ).scalar_one()
            if current_revision != expected_revision:
                raise DomainRevisionConflictError(
                    "Current revision differs from expected revision"
                )

            self._validate_snapshot(connection, config)
            revision = current_revision + 1
            self._insert_snapshot(connection, config, revision)
            connection.execute(
                update(domain_config_current)
                .where(domain_config_current.c.singleton.is_(True))
                .values(revision=revision)
            )
        return DomainSnapshot(
            revision=revision,
            domains=config.domains,
            mappings=config.mappings,
            scope=config.scope,
        )

    @staticmethod
    def _resolve_revision(connection: Connection, revision: int | None) -> int:
        if revision is None:
            return connection.execute(
                select(domain_config_current.c.revision).where(
                    domain_config_current.c.singleton.is_(True)
                )
            ).scalar_one()
        stored_revision = connection.execute(
            select(domain_config_revisions.c.revision).where(
                domain_config_revisions.c.revision == revision
            )
        ).scalar_one_or_none()
        if stored_revision is None:
            raise DomainRevisionNotFoundError("Domain configuration revision not found")
        return stored_revision

    @staticmethod
    def _validate_snapshot(connection: Connection, config: DomainConfig) -> None:
        domain_ids = set(config.domains)
        mapping_keys = {mapping.identity for mapping in config.mappings}
        scope_keys = {key.identity for key in config.scope}
        if (
            len(domain_ids) != len(config.domains)
            or len(mapping_keys) != len(config.mappings)
            or len(scope_keys) != len(config.scope)
        ):
            raise InvalidDomainConfigError(
                "Domain configuration contains duplicate entries"
            )
        if any(mapping.domain_id not in domain_ids for mapping in config.mappings):
            raise InvalidDomainConfigError("Mapping references an unknown domain")

        catalog_ids = {catalog_id for catalog_id, _ in mapping_keys | scope_keys}
        if len(catalog_ids) == 0:
            return
        registered_catalogs = set(
            connection.scalars(
                select(catalogs.c.catalog_id)
                .where(catalogs.c.catalog_id.in_(catalog_ids))
                .order_by(catalogs.c.catalog_id)
                .with_for_update(read=True, key_share=True)
            )
        )
        if registered_catalogs != catalog_ids:
            raise InvalidDomainConfigError(
                "Domain configuration references an unknown catalog"
            )

    @staticmethod
    def _insert_snapshot(
        connection: Connection, config: DomainConfig, revision: int
    ) -> None:
        connection.execute(insert(domain_config_revisions).values(revision=revision))
        if len(config.domains) > 0:
            connection.execute(
                insert(domains),
                [
                    {"revision": revision, "domain_id": domain_id, "position": position}
                    for position, domain_id in enumerate(config.domains)
                ],
            )
        if len(config.mappings) > 0:
            connection.execute(
                insert(namespace_domain_mappings),
                [
                    {
                        "revision": revision,
                        "catalog_id": mapping.catalog_id,
                        "namespace": mapping.namespace,
                        "domain_id": mapping.domain_id,
                        "position": position,
                    }
                    for position, mapping in enumerate(config.mappings)
                ],
            )
        if len(config.scope) > 0:
            connection.execute(
                insert(domain_discovery_scope),
                [
                    {
                        "revision": revision,
                        "catalog_id": key.catalog_id,
                        "namespace": key.namespace,
                        "position": position,
                    }
                    for position, key in enumerate(config.scope)
                ],
            )
