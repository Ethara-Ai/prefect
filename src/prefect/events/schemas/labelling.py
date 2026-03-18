from typing import Dict, Iterable, Iterator, List, Optional, Tuple

from pydantic import RootModel


class LabelDiver:
    """The LabelDiver supports templating use cases for any Labelled object, by
    presenting the labels as a graph of objects that may be accessed by attribute.  For
    example:

        ```python
        diver = LabelDiver({
            'hello.world': 'foo',
            'hello.world.again': 'bar'
        })

        assert str(diver.hello.world) == 'foo'
        assert str(diver.hello.world.again) == 'bar'
        ```

    """

    _value: str
    _divers: Dict[str, "LabelDiver"]
    _labels: Dict[str, str]

    def __init__(self, labels: Dict[str, str], value: str = ""):
        pass

    def __str__(self) -> str:
        pass

    def __repr__(self) -> str:
        pass

    def __len__(self) -> int:
        pass

    def __iter__(self) -> Iterator[Tuple[str, str]]:
        pass

    def __getitem__(self, key: str) -> str:
        pass

    def __getattr__(self, name: str) -> "LabelDiver":
        pass


class Labelled(RootModel[Dict[str, str]]):
    def keys(self) -> Iterable[str]:
        pass

    def items(self) -> Iterable[Tuple[str, str]]:
        pass

    def __getitem__(self, label: str) -> str:
        pass

    def __setitem__(self, label: str, value: str) -> str:
        pass

    def __contains__(self, key: str) -> bool:
        pass

    def get(self, label: str, default: Optional[str] = None) -> Optional[str]:
        pass

    def as_label_value_array(self) -> List[Dict[str, str]]:
        pass

    @property
    def labels(self) -> LabelDiver:
        pass

    def has_all_labels(self, labels: Dict[str, str]) -> bool:
        pass
