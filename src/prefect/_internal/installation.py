import importlib
import subprocess
import sys

import prefect.utilities.processutils


def install_packages(
    packages: list[str], stream_output: bool = False, upgrade: bool = False
):
    """
    Install packages using uv if available, otherwise use pip.
    """
    pass


async def ainstall_packages(
    packages: list[str], stream_output: bool = False, upgrade: bool = False
):
    """
    Install packages using uv if available, otherwise use pip.
    """
    pass
