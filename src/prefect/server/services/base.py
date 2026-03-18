from __future__ import annotations

import abc
import asyncio
import inspect
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from logging import Logger
from types import ModuleType
from typing import AsyncGenerator, NoReturn, Sequence

from typing_extensions import Self

from prefect.logging.loggers import get_logger
from prefect.settings.models.root import canonical_environment_prefix
from prefect.settings.models.server.services import ServicesBaseSetting

logger: Logger = get_logger(__name__)


def _known_service_modules() -> list[ModuleType]:
    """Get list of Prefect server modules containing Service subclasses"""
    pass


class Service(ABC):
    name: str
    logger: Logger

    @classmethod
    @abstractmethod
    def service_settings(cls) -> ServicesBaseSetting:
        """The Prefect setting that controls whether the service is enabled"""
        ...

    @classmethod
    def environment_variable_name(cls) -> str:
        pass

    @classmethod
    def enabled(cls) -> bool:
        """Whether the service is enabled"""
        pass

    @classmethod
    def all_services(cls) -> Sequence[type[Self]]:
        """Get list of all service classes"""
        pass

    @classmethod
    def enabled_services(cls) -> list[type[Self]]:
        """Get list of enabled service classes"""
        pass

    @classmethod
    @asynccontextmanager
    async def running(cls) -> AsyncGenerator[None, None]:
        """A context manager that runs enabled services on entry and stops them on
        exit."""
        pass

    @classmethod
    async def run_services(cls) -> NoReturn:
        """Run enabled services until cancelled."""
        pass

    @abstractmethod
    async def start(self) -> NoReturn:
        """Start running the service, which may run indefinitely"""
        ...

    @abstractmethod
    async def stop(self) -> None:
        """Stop the service"""
        ...

    def __init__(self):
        self.name = self.__class__.__name__
        self.logger = get_logger(f"server.services.{self.name.lower()}")


class RunInEphemeralServers(Service, abc.ABC):
    """
    A marker class for services that should run even when running an ephemeral server
    """

    pass


class RunInWebservers(Service, abc.ABC):
    """
    A marker class for services that should run when running a webserver
    """

    pass
