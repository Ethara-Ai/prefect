"""
Pure Pydantic v2 implementation of function argument validation.

This module provides validation of function arguments without calling the function,
compatible with Python 3.14+ (no Pydantic v1 dependency).
"""

from __future__ import annotations

import inspect
from typing import Any, Callable, ClassVar, Optional

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    create_model,
    field_validator,
)

# Special field names for validation
# These match pydantic.v1.decorator constants for compatibility
V_ARGS_NAME = "v__args"
V_KWARGS_NAME = "v__kwargs"
V_POSITIONAL_ONLY_NAME = "v__positional_only"
V_DUPLICATE_KWARGS = "v__duplicate_kwargs"


class ValidatedFunction:
    """
    Validates function arguments using Pydantic v2 without calling the function.

    This class inspects a function's signature and creates a Pydantic model
    that can validate arguments passed to the function, including handling
    of *args, **kwargs, positional-only parameters, and duplicate arguments.

    Example:
        ```python
        def greet(name: str, age: int = 0):
            return f"Hello {name}, you are {age} years old"

        vf = ValidatedFunction(greet)

        # Validate arguments
        values = vf.validate_call_args(("Alice",), {"age": 30})
        # Returns: {"name": "Alice", "age": 30}

        # Invalid arguments will raise ValidationError
        vf.validate_call_args(("Bob",), {"age": "not a number"})
        # Raises: ValidationError
        ```
    """

    def __init__(
        self,
        function: Callable[..., Any],
        config: ConfigDict | None = None,
    ):
        """
        Initialize the validated function.

        Args:
            function: The function to validate arguments for
            config: Optional Pydantic ConfigDict or dict configuration

        Raises:
            ValueError: If function parameters conflict with internal field names
        """
        pass

    def _build_fields(self) -> tuple[dict[str, Any], bool, bool, bool]:
        """
        Build field definitions from function signature.

        Returns:
            Tuple of (fields_dict, takes_args, takes_kwargs, has_forward_refs)
        """
        pass

    def _create_model(
        self,
        fields: dict[str, Any],
        takes_args: bool,
        takes_kwargs: bool,
        config: ConfigDict | None,
        has_forward_refs: bool,
    ) -> None:
        """Create the Pydantic validation model."""
        pass

    def validate_call_args(
        self, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> dict[str, Any]:
        """
        Validate function arguments and return normalized parameters.

        Args:
            args: Positional arguments
            kwargs: Keyword arguments

        Returns:
            Dictionary mapping parameter names to values

        Raises:
            ValidationError: If arguments don't match the function signature
        """
        pass

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """
        Validate arguments and call the function.

        Args:
            *args: Positional arguments
            **kwargs: Keyword arguments

        Returns:
            The result of calling the function with validated arguments
        """
        pass
