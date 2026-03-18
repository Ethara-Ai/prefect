from contextlib import contextmanager
from typing import Any, Generator
from unittest import mock

from prefect.utilities.dockerutils import ImageBuilder


@contextmanager
def capture_builders() -> Generator[list[ImageBuilder], None, None]:
    """Captures any instances of ImageBuilder created while this context is active"""
    pass
