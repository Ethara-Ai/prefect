import re
from abc import ABC, abstractmethod
from urllib.request import urlopen

import pytest

from prefect.blocks.core import Block

try:
    from PIL import Image

    HAS_PIL = True
except ImportError:
    HAS_PIL = False


class BlockStandardTestSuite(ABC):
    @pytest.fixture
    @abstractmethod
    def block(self) -> type[Block]:
        pass

    def test_has_a_description(self, block: type[Block]) -> None:
        pass

    def test_has_a_documentation_url(self, block: type[Block]) -> None:
        pass

    def test_all_fields_have_a_description(self, block: type[Block]) -> None:
        pass

    def test_has_a_valid_code_example(self, block: type[Block]) -> None:
        pass

    @pytest.mark.skipif(not HAS_PIL, reason="PIL/Pillow is not available")
    def test_has_a_valid_image(self, block: type[Block]) -> None:
        pass
