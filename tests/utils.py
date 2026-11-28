from __future__ import annotations

import dataclasses
import os
import subprocess
import sys
import threading
import time
from typing import Any, Protocol

from watchdog.events import FileSystemEvent, FileSystemEventHandler, SubscriptionInvalidatedEvent
from watchdog.observers.api import EventEmitter, EventQueue, ObservedWatch
from watchdog.utils import platform

Emitter: type[EventEmitter]

if platform.is_linux():
    from watchdog.observers.inotify import InotifyEmitter as Emitter
    from watchdog.observers.inotify import InotifyFullEmitter
elif platform.is_darwin():
    from watchdog.observers.fsevents import FSEventsEmitter as Emitter
elif platform.is_windows():
    from watchdog.observers.read_directory_changes import WindowsApiEmitter as Emitter
elif platform.is_bsd():
    from watchdog.observers.kqueue import KqueueEmitter as Emitter


class RecordingEventHandler(FileSystemEventHandler):
    """Collect events received by an event handler, in dispatch order."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: list[FileSystemEvent] = []
        self._condition = threading.Condition(self._lock)

    @property
    def events(self) -> list[FileSystemEvent]:
        with self._lock:
            return list(self._events)

    def dispatch(self, event: FileSystemEvent) -> None:
        with self._condition:
            self._events.append(event)
            self._condition.notify_all()
        super().dispatch(event)

    def wait_for(
        self,
        predicate: Any = None,
        *,
        count: int = 1,
        timeout: float = 5,
    ) -> FileSystemEvent:
        """Wait until ``count`` events matching ``predicate`` were received.

        :return: the last matching event.
        """
        if predicate is None:
            def predicate(_event: FileSystemEvent) -> bool:
                return True

        with self._condition:
            end = None if timeout is None else time.monotonic() + timeout
            while True:
                matching = [event for event in self._events if predicate(event)]
                if len(matching) >= count:
                    return matching[count - 1]
                remaining = None if end is None else end - time.monotonic()
                if remaining is not None and remaining <= 0:
                    message = f"timed out waiting for {count} matching event(s); got {self._events!r}"
                    raise AssertionError(message)
                self._condition.wait(remaining)

    def wait_for_invalidation(self, *, timeout: float = 5) -> SubscriptionInvalidatedEvent:
        event = self.wait_for(lambda event: isinstance(event, SubscriptionInvalidatedEvent), timeout=timeout)
        assert isinstance(event, SubscriptionInvalidatedEvent)
        return event


class P(Protocol):
    def __call__(self, *args: str) -> str: ...


class StartWatching(Protocol):
    def __call__(
        self,
        *,
        path: bytes | str | None = ...,
        use_full_emitter: bool = ...,
        recursive: bool = ...,
    ) -> EventEmitter: ...


class ExpectEvent(Protocol):
    def __call__(self, expected_event: FileSystemEvent, *, timeout: float = ...) -> None: ...


class StartObserving(Protocol):
    def __call__(
        self,
        *,
        path: bytes | str | None = ...,
        recursive: bool = ...,
        max_pending_events: int | None = ...,
    ) -> tuple[Any, ObservedWatch]: ...


TestEventQueue = EventQueue


@dataclasses.dataclass()
class Helper:
    tmp: str
    emitters: list[EventEmitter] = dataclasses.field(default_factory=list)
    event_queue: TestEventQueue = dataclasses.field(
        default_factory=lambda: EventQueue(merge_repeats=False)
    )
    observers: list[Any] = dataclasses.field(default_factory=list)
    handlers: list[RecordingEventHandler] = dataclasses.field(default_factory=list)

    def joinpath(self, *args: str) -> str:
        return os.path.join(self.tmp, *args)

    def new_observer(
        self,
        *,
        max_pending_events: int | None = None,
        generate_full_events: bool = False,
    ) -> Any:
        """Create an inotify observer and register it for cleanup."""
        from watchdog.observers.inotify import InotifyObserver

        observer = InotifyObserver(
            max_pending_events=max_pending_events,
            generate_full_events=generate_full_events,
        )
        self.observers.append(observer)
        return observer

    def new_handler(self) -> RecordingEventHandler:
        handler = RecordingEventHandler()
        self.handlers.append(handler)
        return handler

    def start_observing(
        self,
        *,
        path: bytes | str | None = None,
        recursive: bool = True,
        max_pending_events: int | None = None,
    ) -> tuple[Any, ObservedWatch]:
        """Schedule ``path`` and start a new inotify observer."""
        observer = self.new_observer(max_pending_events=max_pending_events)
        watch = observer.schedule(self.new_handler(), self.tmp if path is None else path, recursive=recursive)
        observer.start()
        return observer, watch

    def start_watching(
        self,
        *,
        path: bytes | str | None = None,
        use_full_emitter: bool = False,
        recursive: bool = True,
    ) -> EventEmitter:
        # TODO: check if other platforms expect the trailing slash (e.g. `p('')`)
        path = self.tmp if path is None else path

        watcher = ObservedWatch(path, recursive=recursive)
        emitter_cls = InotifyFullEmitter if platform.is_linux() and use_full_emitter else Emitter
        emitter = emitter_cls(self.event_queue, watcher)

        if platform.is_darwin():
            # TODO: I think this could be better...  .suppress_history should maybe
            #       become a common attribute.
            from watchdog.observers.fsevents import FSEventsEmitter

            assert isinstance(emitter, FSEventsEmitter)
            emitter.suppress_history = True

        self.emitters.append(emitter)
        emitter.start()

        return emitter

    def expect_event(self, expected_event: FileSystemEvent, timeout: float = 2) -> None:
        """Utility function to wait up to `timeout` seconds for an `event_type` for `path` to show up in the queue.

        Provides some robustness for the otherwise flaky nature of asynchronous notifications.
        """
        assert self.event_queue.get(timeout=timeout)[0] == expected_event

    def close(self) -> None:
        for observer in self.observers:
            observer.stop()
        for observer in self.observers:
            if observer.is_alive():
                observer.join(5)
        self.observers = []

        for emitter in self.emitters:
            emitter.stop()

        for emitter in self.emitters:
            if emitter.is_alive():
                emitter.join(5)

        alive = [emitter.is_alive() for emitter in self.emitters]
        self.emitters = []
        assert alive == [False] * len(alive)


def run_isolated_test(path):
    isolated_test_prefix = os.path.join("tests", "isolated")
    path = os.path.abspath(os.path.join(isolated_test_prefix, path))

    src_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
    new_env = os.environ.copy()
    new_env["PYTHONPATH"] = os.pathsep.join([*sys.path, src_dir])

    new_argv = [sys.executable, path]

    p = subprocess.Popen(
        new_argv,
        env=new_env,
    )

    # in case test goes haywire, don't let it run forever
    timeout = 10
    try:
        p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        raise

    assert p.returncode == 0
