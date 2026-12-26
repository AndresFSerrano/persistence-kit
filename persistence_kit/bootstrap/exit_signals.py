import asyncio
import signal
import threading
from collections.abc import Callable
from typing import Any

EXIT_SIGNALS = tuple(
    getattr(signal, name) for name in ("SIGTERM", "SIGINT", "SIGBREAK") if hasattr(signal, name)
)


def _chained(
    previous: Callable[[int, Any], Any], loop: asyncio.AbstractEventLoop, act: Callable[[], None]
) -> Callable[[int, Any], None]:
    def handle(number: int, stack: Any) -> None:
        if not loop.is_closed():
            loop.call_soon_threadsafe(act)
        previous(number, stack)

    return handle


def before_exit(act: Callable[[], None]) -> None:
    """Runs something as soon as the process is asked to end, besides what it already did with that signal.

    The web server waits for the open connections before it closes the service, and a stream of events never ends
    on its own: without this the service would hang until it is killed.
    """
    if threading.current_thread() is not threading.main_thread():
        return
    loop = asyncio.get_running_loop()
    for number in EXIT_SIGNALS:
        previous = signal.getsignal(number)
        if callable(previous):
            signal.signal(number, _chained(previous, loop, act))


def exit_requested() -> asyncio.Event:
    """An event that is set when the process is asked to end, instead of ending it: for a program without a server."""
    asked = asyncio.Event()
    loop = asyncio.get_running_loop()

    def handle(_number: int, _stack: Any) -> None:
        loop.call_soon_threadsafe(asked.set)

    for number in EXIT_SIGNALS:
        signal.signal(number, handle)
    return asked
