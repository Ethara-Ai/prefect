import inspect
import sys
import typing
import warnings

import pydantic


def is_v1_model(v: typing.Any) -> bool:
    pass


def is_v1_type(v: typing.Any) -> bool:
    pass


def has_v1_type_as_param(signature: inspect.Signature) -> bool:
    pass
