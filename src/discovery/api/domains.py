"""Endpoints for the versioned domain registry."""

from http import HTTPStatus
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict
from sqlalchemy.exc import SQLAlchemyError

from discovery.api.auth import Role, require_role, require_roles
from discovery.db.domains import (
    DomainRegistryRepository,
    DomainRevisionConflictError,
    DomainRevisionNotFoundError,
    InvalidDomainConfigError,
)
from discovery.domain_registry import (
    DomainClassification,
    DomainConfig,
    DomainSnapshot,
    NamespaceKey,
    RevisionNumber,
)

router = APIRouter(prefix="/v1/domains", tags=["domains"])
_read_domains = Depends(require_roles(Role.READER, Role.ADMIN))


class DomainPublication(DomainConfig):
    expected_revision: RevisionNumber


class DomainClassificationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    left: NamespaceKey
    right: NamespaceKey
    revision: RevisionNumber | None = None


def _get_domain_repository(request: Request) -> DomainRegistryRepository:
    return DomainRegistryRepository(request.app.state.engine)


DomainRepositoryDependency = Annotated[
    DomainRegistryRepository, Depends(_get_domain_repository)
]


@router.get("", dependencies=[_read_domains])
def get_domains(
    repository: DomainRepositoryDependency,
    revision: Annotated[int | None, Query(ge=0)] = None,
) -> DomainSnapshot:
    try:
        return repository.get_snapshot(revision)
    except DomainRevisionNotFoundError as error:
        raise HTTPException(
            status_code=HTTPStatus.NOT_FOUND, detail=str(error)
        ) from error
    except SQLAlchemyError:
        raise HTTPException(
            status_code=HTTPStatus.SERVICE_UNAVAILABLE,
            detail="Domain registry unavailable",
        ) from None


@router.put("", dependencies=[Depends(require_role(Role.ADMIN))])
def publish_domains(
    repository: DomainRepositoryDependency, publication: DomainPublication
) -> DomainSnapshot:
    try:
        return repository.publish(
            publication, expected_revision=publication.expected_revision
        )
    except DomainRevisionConflictError as error:
        raise HTTPException(
            status_code=HTTPStatus.CONFLICT, detail=str(error)
        ) from error
    except InvalidDomainConfigError as error:
        raise HTTPException(
            status_code=HTTPStatus.UNPROCESSABLE_CONTENT, detail=str(error)
        ) from error
    except SQLAlchemyError:
        raise HTTPException(
            status_code=HTTPStatus.SERVICE_UNAVAILABLE,
            detail="Domain registry unavailable",
        ) from None


@router.post("/classify", dependencies=[_read_domains])
def classify_domains(
    repository: DomainRepositoryDependency, pair: DomainClassificationRequest
) -> DomainClassification:
    try:
        return repository.classify(pair.left, pair.right, pair.revision)
    except DomainRevisionNotFoundError as error:
        raise HTTPException(
            status_code=HTTPStatus.NOT_FOUND, detail=str(error)
        ) from error
    except SQLAlchemyError:
        raise HTTPException(
            status_code=HTTPStatus.SERVICE_UNAVAILABLE,
            detail="Domain registry unavailable",
        ) from None
