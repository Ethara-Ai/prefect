import asyncio
import os
import signal
import subprocess
import sys
import threading
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from types import FrameType
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    AnyStr,
    Callable,
    Optional,
    TextIO,
    Union,
    cast,
    overload,
)

import anyio
import anyio.abc
from anyio.streams.text import TextReceiveStream, TextSendStream
from typing_extensions import TypeAlias, TypeVar

if TYPE_CHECKING:
    from _typeshed import StrOrBytesPath

TextSink: TypeAlias = Union[anyio.AsyncFile[AnyStr], TextIO, TextSendStream]
PrintFn: TypeAlias = Callable[[str], object]
T = TypeVar("T", infer_variance=True)

if sys.platform == "win32":
    from ctypes import WINFUNCTYPE, c_int, c_uint, windll

    _windows_process_group_pids = set()

    @WINFUNCTYPE(c_int, c_uint)
    def _win32_ctrl_handler(dwCtrlType: object) -> int:
        """
        A callback function for handling CTRL events cleanly on Windows. When called,
        this function will terminate all running win32 subprocesses the current
        process started in new process groups.
        """
        pass

    # anyio process wrapper classes
    @dataclass(eq=False)
    class StreamReaderWrapper(anyio.abc.ByteReceiveStream):
        _stream: asyncio.StreamReader

        async def receive(self, max_bytes: int = 65536) -> bytes:
            pass

        async def aclose(self) -> None:
            pass

    @dataclass(eq=False)
    class StreamWriterWrapper(anyio.abc.ByteSendStream):
        _stream: asyncio.StreamWriter

        async def send(self, item: bytes) -> None:
            pass

        async def aclose(self) -> None:
            pass

    @dataclass(eq=False)
    class Process(anyio.abc.Process):
        _process: asyncio.subprocess.Process
        _stdin: Union[StreamWriterWrapper, None]
        _stdout: Union[StreamReaderWrapper, None]
        _stderr: Union[StreamReaderWrapper, None]

        async def aclose(self) -> None:
            pass

        async def wait(self) -> int:
            pass

        def terminate(self) -> None:
            pass

        def kill(self) -> None:
            pass

        def send_signal(self, signal: int) -> None:
            pass

        @property
        def pid(self) -> int:
            pass

        @property
        def returncode(self) -> Union[int, None]:
            pass

        @property
        def stdin(self) -> Union[anyio.abc.ByteSendStream, None]:
            pass

        @property
        def stdout(self) -> Union[anyio.abc.ByteReceiveStream, None]:
            pass

        @property
        def stderr(self) -> Union[anyio.abc.ByteReceiveStream, None]:
            pass

    async def _open_anyio_process(
        command: Union[str, bytes, list["StrOrBytesPath"]],
        *,
        stdin: Union[int, IO[Any], None] = None,
        stdout: Union[int, IO[Any], None] = None,
        stderr: Union[int, IO[Any], None] = None,
        cwd: Optional["StrOrBytesPath"] = None,
        env: Optional[Mapping[str, str]] = None,
        start_new_session: bool = False,
        **kwargs: Any,
    ) -> Process:
        """
        Open a subprocess and return a `Process` object.

        Args:
            command: The command to run
            kwargs: Additional arguments to pass to `asyncio.create_subprocess_exec`

        Returns:
            A `Process` object
        """
        pass


@asynccontextmanager
async def open_process(
    command: list[str], **kwargs: Any
) -> AsyncGenerator[anyio.abc.Process, Any]:
    """
    Like `anyio.open_process` but with:
    - Support for Windows command joining
    - Termination of the process on exception during yield
    - Forced cleanup of process resources during cancellation
    """
    pass


@overload
async def run_process(
    command: list[str],
    *,
    stream_output: Union[
        bool, tuple[Optional[TextSink[str]], Optional[TextSink[str]]]
    ] = ...,
    task_status: anyio.abc.TaskStatus[T] = ...,
    task_status_handler: Callable[[anyio.abc.Process], T] = ...,
    **kwargs: Any,
) -> anyio.abc.Process: ...


@overload
async def run_process(
    command: list[str],
    *,
    stream_output: Union[
        bool, tuple[Optional[TextSink[str]], Optional[TextSink[str]]]
    ] = ...,
    task_status: Optional[anyio.abc.TaskStatus[int]] = ...,
    task_status_handler: None = None,
    **kwargs: Any,
) -> anyio.abc.Process: ...


@overload
async def run_process(
    command: list[str],
    *,
    stream_output: Union[
        bool, tuple[Optional[TextSink[str]], Optional[TextSink[str]]]
    ] = False,
    task_status: Optional[anyio.abc.TaskStatus[T]] = None,
    task_status_handler: Optional[Callable[[anyio.abc.Process], T]] = None,
    **kwargs: Any,
) -> anyio.abc.Process: ...


async def run_process(
    command: list[str],
    *,
    stream_output: Union[
        bool, tuple[Optional[TextSink[str]], Optional[TextSink[str]]]
    ] = False,
    task_status: Optional[anyio.abc.TaskStatus[T]] = None,
    task_status_handler: Optional[Callable[[anyio.abc.Process], T]] = None,
    **kwargs: Any,
) -> anyio.abc.Process:
    """
    Like `anyio.run_process` but with:

    - Use of our `open_process` utility to ensure resources are cleaned up
    - Simple `stream_output` support to connect the subprocess to the parent stdout/err
    - Support for submission with `TaskGroup.start` marking as 'started' after the
        process has been created. When used, the PID is returned to the task status.

    """
    pass


async def consume_process_output(
    process: anyio.abc.Process,
    stdout_sink: Optional[TextSink[str]] = None,
    stderr_sink: Optional[TextSink[str]] = None,
) -> None:
    pass


async def stream_text(
    source: TextReceiveStream, *sinks: Optional[TextSink[str]]
) -> None:
    pass


def _register_signal(
    signum: int,
    handler: Optional[
        Union[Callable[[int, Optional[FrameType]], Any], int, signal.Handlers]
    ],
) -> None:
    pass


def forward_signal_handler(
    pid: int, signum: int, *signums: int, process_name: str, print_fn: PrintFn
) -> None:
    """Forward subsequent signum events (e.g. interrupts) to respective signums."""
    pass


def setup_signal_handlers_server(
    pid: int, process_name: str, print_fn: PrintFn
) -> None:
    """Handle interrupts of the server gracefully."""
    pass


def setup_signal_handlers_agent(pid: int, process_name: str, print_fn: PrintFn) -> None:
    """Handle interrupts of the agent gracefully."""
    pass


def setup_signal_handlers_worker(
    pid: int, process_name: str, print_fn: PrintFn
) -> None:
    """Handle interrupts of workers gracefully."""
    pass


def get_sys_executable() -> str:
    # python executable needs to be quotable on windows
    pass
