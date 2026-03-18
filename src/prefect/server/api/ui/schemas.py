from typing import TYPE_CHECKING, Any

from fastapi import Body, Depends, HTTPException

from prefect._internal.compatibility.starlette import status
from prefect.logging import get_logger
from prefect.server.database import PrefectDBInterface, provide_database_interface
from prefect.server.schemas.responses import SchemaValuesValidationResponse
from prefect.server.utilities.server import APIRouter
from prefect.utilities.schema_tools.hydration import HydrationContext, hydrate
from prefect.utilities.schema_tools.validation import (
    CircularSchemaRefError,
    build_error_obj,
    is_valid_schema,
    preprocess_schema,
    validate,
)

if TYPE_CHECKING:
    import logging

router: APIRouter = APIRouter(prefix="/ui/schemas", tags=["UI", "Schemas"])

logger: "logging.Logger" = get_logger("server.api.ui.schemas")


@router.post("/validate")
async def validate_obj(
    json_schema: dict[str, Any] = Body(
        ...,
        embed=True,
        alias="schema",
        validation_alias="schema",
        json_schema_extra={"additionalProperties": True},
    ),
    values: dict[str, Any] = Body(
        ..., embed=True, json_schema_extra={"additionalProperties": True}
    ),
    db: PrefectDBInterface = Depends(provide_database_interface),
) -> SchemaValuesValidationResponse:
    pass
