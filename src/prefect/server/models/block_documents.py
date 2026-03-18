"""
Functions for interacting with block document ORM objects.
Intended for internal use by the Prefect REST API.
"""

from copy import copy
from typing import Dict, List, Optional, Sequence, Tuple, TypeVar, Union
from uuid import UUID, uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import Select

import prefect.server.models as models
from prefect.server import schemas
from prefect.server.database import PrefectDBInterface, db_injector, orm_models
from prefect.server.schemas.actions import BlockDocumentReferenceCreate
from prefect.server.schemas.core import BlockDocument
from prefect.server.schemas.filters import BlockSchemaFilter
from prefect.server.utilities.database import UUID as UUIDTypeDecorator
from prefect.utilities.collections import dict_to_flatdict, flatdict_to_dict
from prefect.utilities.names import obfuscate

T = TypeVar("T", bound=tuple)


@db_injector
async def create_block_document(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_document: schemas.actions.BlockDocumentCreate,
) -> BlockDocument:
    # lookup block type name and copy to the block document table
    pass


@db_injector
async def block_document_with_unique_values_exists(
    db: PrefectDBInterface, session: AsyncSession, block_type_id: UUID, name: str
) -> bool:
    pass


def _separate_block_references_from_data(
    block_document_data: Dict,
) -> Tuple[Dict, List[Tuple[str, UUID]]]:
    """
    Separates block document references from block document data so that a block
    document can be saved without references and the corresponding block document
    references can be saved.

    Args:
        block_document_data: Dictionary of block document data passed with request
            to create new block document

    Returns:
        block_document_data_with_out_refs: A copy of the block_document_data supplied
            with the block document references removed.
        block_document_references: A list of tuples each containing the name of the
            field referencing a block document and the ID of the referenced block
            document,
    """
    pass


async def read_block_document_by_id(
    session: AsyncSession,
    block_document_id: UUID,
    include_secrets: bool = False,
) -> Union[BlockDocument, None]:
    pass


async def _construct_full_block_document(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_documents_with_references: Sequence[
        Tuple[orm_models.ORMBlockDocument, Optional[str], Optional[UUID]]
    ],
    parent_block_document: Optional[BlockDocument] = None,
    include_secrets: bool = False,
) -> Optional[BlockDocument]:
    pass


async def _find_parent_block_document(
    session: AsyncSession,
    block_documents_with_references: Sequence[
        Tuple[orm_models.ORMBlockDocument, Optional[str], Optional[UUID]]
    ],
    include_secrets: bool = False,
) -> Union[BlockDocument, None]:
    pass


async def read_block_document_by_name(
    session: AsyncSession,
    name: str,
    block_type_slug: str,
    include_secrets: bool = False,
) -> Union[BlockDocument, None]:
    """
    Read a block document with the given name and block type slug.
    """
    pass


def _apply_block_document_filters(
    db: PrefectDBInterface,
    query: Select[T],
    block_document_filter: Optional[schemas.filters.BlockDocumentFilter] = None,
    block_schema_filter: Optional[schemas.filters.BlockSchemaFilter] = None,
    block_type_filter: Optional[schemas.filters.BlockTypeFilter] = None,
) -> Select[T]:
    # if no filter is provided, one is created that excludes anonymous blocks
    pass


@db_injector
async def read_block_documents(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_document_filter: Optional[schemas.filters.BlockDocumentFilter] = None,
    block_type_filter: Optional[schemas.filters.BlockTypeFilter] = None,
    block_schema_filter: Optional[schemas.filters.BlockSchemaFilter] = None,
    include_secrets: bool = False,
    sort: schemas.sorting.BlockDocumentSort = schemas.sorting.BlockDocumentSort.NAME_ASC,
    offset: Optional[int] = None,
    limit: Optional[int] = None,
) -> List[BlockDocument]:
    """
    Read block documents with an optional limit and offset
    """
    pass


@db_injector
async def count_block_documents(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_document_filter: Optional[schemas.filters.BlockDocumentFilter] = None,
    block_type_filter: Optional[schemas.filters.BlockTypeFilter] = None,
    block_schema_filter: Optional[schemas.filters.BlockSchemaFilter] = None,
) -> int:
    """
    Count block documents that match the filters.
    """
    pass


@db_injector
async def delete_block_document(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_document_id: UUID,
) -> bool:
    pass


@db_injector
async def update_block_document(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_document_id: UUID,
    block_document: schemas.actions.BlockDocumentUpdate,
) -> bool:
    pass


def _find_block_document_reference(
    block_document_references: Sequence[orm_models.BlockDocumentReference],
    name: str,
    reference_block_document_id: UUID,
) -> Optional[orm_models.BlockDocumentReference]:
    pass


@db_injector
async def create_block_document_reference(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_document_reference: schemas.actions.BlockDocumentReferenceCreate,
) -> Union[orm_models.BlockDocumentReference, None]:
    pass


@db_injector
async def delete_block_document_reference(
    db: PrefectDBInterface,
    session: AsyncSession,
    block_document_reference_id: UUID,
) -> bool:
    pass
