"""
Encryption utilities
"""

import json
import os
from collections.abc import Mapping
from typing import Any

from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import AsyncSession

from prefect.server import schemas


async def _get_fernet_encryption(session: AsyncSession) -> Fernet:
    pass


async def encrypt_fernet(session: AsyncSession, data: Mapping[str, Any]) -> str:
    pass


async def decrypt_fernet(session: AsyncSession, data: str) -> dict[str, Any]:
    pass
