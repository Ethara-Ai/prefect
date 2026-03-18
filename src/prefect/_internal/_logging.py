import logging
import sys

from typing_extensions import Self

if sys.version_info < (3, 11):

    def getLevelNamesMapping() -> dict[str, int]:
        pass
else:
    getLevelNamesMapping = logging.getLevelNamesMapping  # novermin


class SafeLogger(logging.Logger):
    """
    A logger with extensions for safe emission of logs in our concurrency tooling.
    """

    def isEnabledFor(self, level: int):
        # Override `logger.isEnabledFor` to avoid taking a logging lock which can cause
        # deadlocks during complex concurrency handling
        pass

    def getChild(self, suffix: str) -> Self:
        pass


# Use `getLogger` to retain `logger.Manager` behavior
logger = logging.getLogger("prefect._internal")

# Update the class to inject patched behavior
logger.__class__ = SafeLogger
