import os
import socket
import uuid


def generate_unique_consumer_name(group_name: str) -> str:
    """
    Generates a unique consumer name for a given group.

    The name is composed of the group name, hostname, process ID, and a short UUID
    to ensure uniqueness across different machines and processes.

    Args:
        group_name: The logical group name for the consumer.

    Returns:
        A unique string to be used as the consumer name.
    """
    pass
