# ruff: noqa: INP001, T201, TRY003
"""Terminal demo of bounded inotify subscriptions.

Run it with the source tree on the path::

    PYTHONPATH=src python3 demo/subscription_demo.py

It shows, in order:

1. the backlog limit invalidating a subscription while its consumer is slow;
2. the kernel queue overflow invalidating a subscription (injected through a
   fake inotify descriptor, so it is reproducible on any machine);
3. rescanning and resubscribing, then receiving ordinary events again.
"""

from __future__ import annotations

import os
import select
import shutil
import struct
import tempfile
import threading
import time
from contextlib import ExitStack
from unittest.mock import patch

from watchdog.events import (
    FileCreatedEvent,
    FileSystemEventHandler,
    SubscriptionInvalidatedEvent,
)
from watchdog.observers import inotify_c
from watchdog.observers.inotify import InotifyObserver


def banner(title: str) -> None:
    print(f"\n=== {title} ===")


class RescanningHandler(FileSystemEventHandler):
    """Print events, and rescan plus resubscribe on invalidation."""

    def __init__(self, name: str, observer: InotifyObserver, directory: str) -> None:
        self.name = name
        self.observer = observer
        self.directory = directory
        self.watch = None
        self.done = threading.Event()
        self.recovered = threading.Event()

    def on_subscription_invalidated(self, event: SubscriptionInvalidatedEvent) -> None:
        print(f"[{self.name}] INVALIDATED reason={event.reason.value!s} watch_path={event.src_path}")
        print(f"[{self.name}] rescanning {self.directory}: {sorted(os.listdir(self.directory))}")
        # The old subscription is terminal: cancel it and subscribe again.
        self.observer.unschedule(event.watch)
        self.watch = self.observer.schedule(self, self.directory, recursive=False)
        print(f"[{self.name}] resubscribed: state={self.watch.subscription.state.value}")
        self.done.set()

    def on_created(self, event: FileCreatedEvent) -> None:
        print(f"[{self.name}] created {os.path.basename(event.src_path)}")
        self.recovered.set()


def demo_backlog_limit(directory: str) -> None:
    banner("1. backlog limit invalidates the subscription")
    gate = threading.Event()

    class SlowHandler(RescanningHandler):
        def on_created(self, event: FileCreatedEvent) -> None:
            gate.wait(5)  # hold the dispatcher so the backlog grows
            super().on_created(event)

    observer = InotifyObserver(max_pending_events=20)
    handler = SlowHandler("backlog", observer, directory)
    watch = observer.schedule(handler, directory, recursive=False)
    observer.start()
    try:
        for index in range(200):
            with open(os.path.join(directory, f"a-{index}"), "a"):
                pass
        if not handler.done.wait(10):
            raise RuntimeError("no invalidation notification")
        print(f"old subscription state={watch.subscription.state.value} reason={watch.subscription.reason.value}")
        gate.set()
        wait_for(lambda: observer.event_queue.qsize() == 0)
        with open(os.path.join(directory, "after-backlog"), "a"):
            pass
        time.sleep(0.6)
        print(f"new subscription state={handler.watch.subscription.state.value}")
    finally:
        gate.set()
        observer.stop()
        observer.join(5)


def demo_kernel_overflow() -> None:
    banner("2. kernel queue overflow invalidates the subscription")

    class FakeFD:
        last = 0

        def __init__(self) -> None:
            self.wds: list[int] = []
            self.buf = b""

    directory = tempfile.mkdtemp()
    fd = FakeFD()
    select_bkp = select.select
    poll_bkp = select.poll
    read_bkp = os.read
    close_bkp = os.close

    def fake_select(read_list, *args, **kwargs):
        if fd in read_list:
            return [fd], [], []
        return select_bkp(read_list, *args, **kwargs)

    class FakePoll:
        def __init__(self) -> None:
            self._orig = poll_bkp()
            self._fake = False

        def register(self, descriptor, *args, **kwargs):
            if descriptor is fd:
                self._fake = True
                return None
            return self._orig.register(descriptor, *args, **kwargs)

        def poll(self, *args, **kwargs):
            return [(fd, select.POLLIN)] if self._fake else self._orig.poll(*args, **kwargs)

    def fake_read(descriptor, length):
        if descriptor is fd:
            result, fd.buf = fd.buf[:length], fd.buf[length:]
            return result
        return read_bkp(descriptor, length)

    def fake_close(descriptor):
        if descriptor is not fd:
            close_bkp(descriptor)

    def fake_init():
        return fd

    def fake_add_watch(descriptor, path, mask):
        FakeFD.last += 1
        descriptor.wds.append(FakeFD.last)
        return FakeFD.last

    def fake_rm_watch(descriptor, wd):
        if wd in descriptor.wds:
            descriptor.wds.remove(wd)
        return 0

    with ExitStack() as stack:
        stack.enter_context(patch.object(os, "read", new=fake_read))
        stack.enter_context(patch.object(os, "close", new=fake_close))
        stack.enter_context(patch.object(inotify_c, "inotify_init", new=fake_init))
        stack.enter_context(patch.object(inotify_c, "inotify_add_watch", new=fake_add_watch))
        stack.enter_context(patch.object(inotify_c, "inotify_rm_watch", new=fake_rm_watch))
        stack.enter_context(patch.object(select, "select", new=fake_select))
        stack.enter_context(patch.object(select, "poll", new=FakePoll))

        observer = InotifyObserver(max_pending_events=1000)
        handler = RescanningHandler("overflow", observer, directory)
        watch = observer.schedule(handler, directory, recursive=False)
        observer.start()
        try:
            wait_for(lambda: fd.wds)
            const = inotify_c.InotifyConstants()
            fd.buf += struct.pack("=iIII", -1, const.IN_Q_OVERFLOW, 0, 0)
            if not handler.done.wait(5):
                raise RuntimeError("no invalidation notification")
            print(f"old subscription lost its trust: reason={watch.subscription.reason.value}")
            # Receive an ordinary event through the new subscription again.
            fd.buf += struct.pack(
                "=iIII16s",
                fd.wds[0],
                const.IN_CLOSE_WRITE,
                0,
                16,
                b"recovered" + b"\0" * 7,
            )
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not handler.recovered:
                time.sleep(0.01)
            if not handler.recovered:
                raise RuntimeError("the new subscription received no event")
            print("new subscription delivered the ordinary event again")
        finally:
            observer.stop()
            observer.join(5)
            shutil.rmtree(directory, ignore_errors=True)


def demo_resubscribe(directory: str) -> None:
    banner("3. resubscribe after invalidation and receive events again")
    gate = threading.Event()

    class SlowHandler(RescanningHandler):
        def on_created(self, event: FileCreatedEvent) -> None:
            gate.wait(5)
            super().on_created(event)

    observer = InotifyObserver(max_pending_events=5)
    handler = SlowHandler("resubscribe", observer, directory)
    watch = observer.schedule(handler, directory, recursive=False)
    observer.start()
    try:
        print(f"initial subscription state={watch.subscription.state.value}")
        for index in range(50):
            with open(os.path.join(directory, f"b-{index}"), "a"):
                pass
        if not handler.done.wait(10):
            raise RuntimeError("no invalidation notification")
        gate.set()
        wait_for(lambda: observer.event_queue.qsize() == 0)
        new_watch = handler.watch
        print(f"new subscription state={new_watch.subscription.state.value} (old is {watch.subscription.state.value})")
        with open(os.path.join(directory, "ordinary-event"), "a"):
            pass
        time.sleep(0.6)
        print(f"new subscription still {new_watch.subscription.state.value}")
    finally:
        gate.set()
        observer.stop()
        observer.join(5)


def wait_for(predicate, timeout: float = 5) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.01)
    raise TimeoutError


def main() -> None:
    directory = tempfile.mkdtemp()
    print(f"watching {directory}")
    try:
        demo_backlog_limit(directory)
        shutil.rmtree(directory, ignore_errors=True)
        directory = tempfile.mkdtemp()
        demo_kernel_overflow()
        directory = tempfile.mkdtemp()
        demo_resubscribe(directory)
    finally:
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    main()
