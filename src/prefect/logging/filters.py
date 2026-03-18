import logging
from typing import Any

from prefect.utilities.collections import visit_collection
from prefect.utilities.names import obfuscate


def redact_substr(obj: Any, substr: str) -> Any:
    """
    Redact a string from a potentially nested object.

    Args:
        obj: The object to redact the string from
        substr: The string to redact.

    Returns:
        Any: The object with the API key redacted.
    """
    pass


class ObfuscateApiKeyFilter(logging.Filter):
    """
    A logging filter that obfuscates any string that matches the obfuscate_string function.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        # Need to import here to avoid circular imports
        pass
