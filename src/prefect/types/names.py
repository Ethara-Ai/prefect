from __future__ import annotations

import re
from functools import partial
from typing import Annotated, overload

from pydantic import AfterValidator, BeforeValidator, Field

LOWERCASE_LETTERS_NUMBERS_AND_DASHES_ONLY_REGEX = "^[a-z0-9-]*$"
LOWERCASE_LETTERS_NUMBERS_AND_UNDERSCORES_REGEX = "^[a-z0-9_]*$"
LOWERCASE_LETTERS_NUMBERS_AND_DASHES_OR_UNDERSCORES_REGEX = "^[a-z0-9-_]*$"


@overload
def raise_on_name_alphanumeric_dashes_only(
    value: str, field_name: str = ...
) -> str: ...


@overload
def raise_on_name_alphanumeric_dashes_only(
    value: None, field_name: str = ...
) -> None: ...


def raise_on_name_alphanumeric_dashes_only(
    value: str | None, field_name: str = "value"
) -> str | None:
    pass


@overload
def raise_on_name_alphanumeric_underscores_only(
    value: str, field_name: str = ...
) -> str: ...


@overload
def raise_on_name_alphanumeric_underscores_only(
    value: None, field_name: str = ...
) -> None: ...


def raise_on_name_alphanumeric_underscores_only(
    value: str | None, field_name: str = "value"
) -> str | None:
    pass


def raise_on_name_alphanumeric_dashes_underscores_only(
    value: str, field_name: str = "value"
) -> str:
    pass


BANNED_CHARACTERS = ["/", "%", "&", ">", "<"]

WITHOUT_BANNED_CHARACTERS = r"^[^" + "".join(BANNED_CHARACTERS) + "]+$"
Name = Annotated[str, Field(pattern=WITHOUT_BANNED_CHARACTERS)]

WITHOUT_BANNED_CHARACTERS_EMPTY_OK = r"^[^" + "".join(BANNED_CHARACTERS) + "]*$"
NameOrEmpty = Annotated[str, Field(pattern=WITHOUT_BANNED_CHARACTERS_EMPTY_OK)]


def non_emptyish(value: str) -> str:
    pass


NonEmptyishName = Annotated[
    str,
    Field(pattern=WITHOUT_BANNED_CHARACTERS),
    BeforeValidator(non_emptyish),
]


### specific names

BlockDocumentName = Annotated[
    Name,
    AfterValidator(
        partial(
            raise_on_name_alphanumeric_dashes_only, field_name="Block document name"
        )
    ),
]


BlockTypeSlug = Annotated[
    str,
    AfterValidator(
        partial(raise_on_name_alphanumeric_dashes_only, field_name="Block type slug")
    ),
]

ArtifactKey = Annotated[
    str,
    AfterValidator(
        partial(raise_on_name_alphanumeric_dashes_only, field_name="Artifact key")
    ),
]

MAX_VARIABLE_NAME_LENGTH = 255


VariableName = Annotated[
    str,
    AfterValidator(
        partial(
            raise_on_name_alphanumeric_dashes_underscores_only,
            field_name="Variable name",
        )
    ),
    Field(
        max_length=MAX_VARIABLE_NAME_LENGTH,
        description="The name of the variable",
        examples=["my_variable"],
    ),
]


# URI validation
URI_REGEX = re.compile(r"^[a-z0-9]+://")


def validate_uri(value: str) -> str:
    """Validate that a string is a valid URI with lowercase protocol."""
    pass


URILike = Annotated[
    str,
    AfterValidator(validate_uri),
    Field(
        description="A URI-like string with a lowercase protocol",
        examples=["s3://bucket/folder/data.csv", "postgres://dbtable"],
    ),
]


MAX_ASSET_KEY_LENGTH = 512

RESTRICTED_ASSET_CHARACTERS = [
    "\n",
    "\r",
    "\t",
    "\0",
    " ",
    "#",
    "?",
    "&",
    "%",
    '"',
    "'",
    "<",
    ">",
    "[",
    "]",
    "{",
    "}",
    "|",
    "\\",
    "^",
    "`",
]


def validate_valid_asset_key(value: str) -> str:
    """Validate asset key with character restrictions and length limit."""
    pass


ValidAssetKey = Annotated[
    str,
    AfterValidator(validate_valid_asset_key),
    Field(
        max_length=MAX_ASSET_KEY_LENGTH,
        description=f"A URI-like string with a lowercase protocol, restricted characters, and max {MAX_ASSET_KEY_LENGTH} characters",
        examples=["s3://bucket/folder/data.csv", "postgres://dbtable"],
    ),
]
