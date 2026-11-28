"""Tests for bounded subscriptions of the inotify observer.

Two kinds of invalidation are covered:

* the application backlog limit (:class:`InotifyObserver` with
  ``max_pending_events``);
* the kernel inotify queue overflow, injected through the fake inotify
  descriptor and raw event records of :mod:`tests.test_inotify_c`.

The bounded mode is Linux-only, hence the module-level skip.
"""

from __future__ import annotations

import os
import threading
import time

import pytest

from watchdog.utils import platform

if not platform.is_linux():
    pytest.skip("GNU/Linux only.", allow_module_level=True)

from typing import TYPE_CHECKING

from watchdog.events import (
    FileCreatedEvent,
    FileModifiedEvent,
    FileMovedEvent,
    SubscriptionInvalidatedEvent,
)
from watchdog.observers import inotify_c
from watchdog.observers.api import EventQueue
from watchdog.observers.inotify import InotifyObserver
from watchdog.observers.inotify_buffer import InotifyBuffer
from watchdog.observers.subscription import (
    SubscriptionInvalidationReason,
    SubscriptionState,
)
from watchdog.utils.delayed_queue import DelayedQueue

from .shell import mkfile
from .test_inotify_c import fake_inotify, struct_inotify
from .utils import RecordingEventHandler

if TYPE_CHECKING:
    from collections.abc import Callable

    from .utils import Helper, P, StartObserving

# A backlog limit large enough for the events of a single file creation on
# Linux (created, opened, closed, parent modified...), but small enough to be
# overflowed on purpose.
LIMIT = 10


class GatedHandler(RecordingEventHandler):
    """Handler that holds the dispatcher until the test opens the gate."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = threading.Event()
        self.gate.set()
        self.entered = threading.Event()

    def dispatch(self, event) -> None:
        self.entered.set()
        self.gate.wait(5)
        super().dispatch(event)


def make_files(helper: Helper, count: int = 200) -> None:
    for index in range(count):
        mkfile(helper.joinpath(f"flood-{index}"))


def wait_until(predicate: Callable[[], bool], timeout: float = 5) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.01)
    message = "condition not met before timeout"
    raise AssertionError(message)


def test_constructor_requires_a_positive_integer() -> None:
    for value in (0, -1, 1.5, "3", True):
        with pytest.raises(ValueError, match="max_pending_events"):
            InotifyObserver(max_pending_events=value)  # type: ignore[arg-type]

    assert InotifyObserver().max_pending_events is None
    assert InotifyObserver(max_pending_events=1).max_pending_events == 1


def test_unbounded_mode_is_unchanged(helper: Helper, start_observing: StartObserving) -> None:
    _observer, watch = start_observing()

    with open(helper.joinpath("a"), "a"):
        pass

    time.sleep(0.3)
    assert watch.subscription.state is SubscriptionState.NORMAL
    assert watch.subscription.reason is None

    # The queue API still accounts for the backlog, without enforcing it.
    event_queue = EventQueue()
    event_queue.put_event(FileModifiedEvent("x"), watch, max_pending=None)
    event_queue.put_event(FileModifiedEvent("y"), watch, max_pending=None)
    assert event_queue.pending_count(watch.subscription) == 2


def test_backlog_limit_invalidates_and_notifies(helper: Helper) -> None:
    handler = GatedHandler()
    helper.handlers.append(handler)
    observer = helper.new_observer(max_pending_events=LIMIT)
    watch = observer.schedule(handler, helper.tmp)
    handler.gate.clear()
    observer.start()

    # Make the dispatcher pick one event and hold it, so that it is provably
    # "being dispatched" when the invalidation happens.
    mkfile(helper.joinpath("first"))
    wait_until(handler.entered.is_set)

    make_files(helper)

    # The subscription is invalidated as soon as the next event does not fit;
    # the producer does not wait for the blocked consumer.
    wait_until(lambda: watch.subscription.state is SubscriptionState.INVALIDATED)

    handler.gate.set()
    notification = handler.wait_for_invalidation()

    assert notification.watch is watch
    assert notification.reason is SubscriptionInvalidationReason.PENDING_EVENTS_LIMIT_EXCEEDED
    assert notification.src_path == watch.path
    # The query reports the same state and reason as the notification.
    assert watch.subscription.state is SubscriptionState.INVALIDATED
    assert watch.subscription.reason is notification.reason

    # Ordinary events of the invalidated subscription were discarded; only the
    # one being dispatched was allowed to complete.
    time.sleep(0.2)
    ordinary = [event for event in handler.events if not isinstance(event, SubscriptionInvalidatedEvent)]
    assert len(ordinary) == 1
    assert observer.event_queue.pending_count(watch.subscription) == 0


def test_notification_bypasses_type_filter_and_quota(helper: Helper) -> None:
    handler = GatedHandler()
    helper.handlers.append(handler)
    observer = helper.new_observer(max_pending_events=LIMIT)
    # Only creation events pass this watch filter.
    watch = observer.schedule(handler, helper.tmp, event_filter=[FileCreatedEvent])
    handler.gate.clear()
    observer.start()

    make_files(helper)
    wait_until(lambda: watch.subscription.state is SubscriptionState.INVALIDATED)
    handler.gate.set()

    notification = handler.wait_for_invalidation()
    assert notification.reason is SubscriptionInvalidationReason.PENDING_EVENTS_LIMIT_EXCEEDED
    # The notification is delivered although the filter does not list its
    # class, and ordinary filtered-out events are not delivered either.
    assert all(isinstance(event, (FileCreatedEvent, SubscriptionInvalidatedEvent)) for event in handler.events)


def test_notification_is_sent_only_once(helper: Helper) -> None:
    handler = helper.new_handler()
    observer = helper.new_observer(max_pending_events=1)
    observer.schedule(handler, helper.tmp)
    observer.start()

    make_files(helper)
    handler.wait_for_invalidation()

    make_files(helper, count=50)
    time.sleep(0.5)
    notifications = [event for event in handler.events if isinstance(event, SubscriptionInvalidatedEvent)]
    assert len(notifications) == 1


def test_other_subscriptions_keep_receiving_events(helper: Helper, p: P) -> None:
    os.mkdir(p("flooded"))
    os.mkdir(p("healthy"))
    observer = helper.new_observer(max_pending_events=LIMIT)
    flooded_handler = GatedHandler()
    helper.handlers.append(flooded_handler)
    healthy_handler = helper.new_handler()
    flooded_watch = observer.schedule(flooded_handler, p("flooded"))
    healthy_watch = observer.schedule(healthy_handler, p("healthy"))
    flooded_handler.gate.clear()
    observer.start()

    for index in range(200):
        mkfile(p("flooded", f"f-{index}"))

    wait_until(lambda: flooded_watch.subscription.state is SubscriptionState.INVALIDATED)
    flooded_handler.gate.set()
    flooded_handler.wait_for_invalidation()

    mkfile(p("healthy", "still-alive"))
    event = healthy_handler.wait_for(lambda event: isinstance(event, FileCreatedEvent))
    assert event.src_path == p("healthy", "still-alive")
    assert healthy_watch.subscription.state is SubscriptionState.NORMAL


def test_unschedule_discards_pending_events(helper: Helper) -> None:
    handler = helper.new_handler()
    observer = helper.new_observer()
    watch = observer.schedule(handler, helper.tmp)

    # No dispatcher thread is running: queued events stay pending.
    emitter = next(iter(observer.emitters))
    for index in range(5):
        emitter.queue_event(FileModifiedEvent(helper.joinpath(f"queued-{index}")))
    assert observer.event_queue.pending_count(watch.subscription) == 5

    observer.unschedule(watch)

    assert watch.subscription.state is SubscriptionState.CANCELLED
    assert watch.subscription.reason is None
    assert observer.event_queue.pending_count(watch.subscription) == 0
    assert observer.event_queue.qsize() == 0
    assert handler.events == []


def test_stop_discards_pending_events(helper: Helper) -> None:
    handler = GatedHandler()
    helper.handlers.append(handler)
    observer = helper.new_observer()
    watch = observer.schedule(handler, helper.tmp)
    handler.gate.clear()
    observer.start()

    emitter = next(iter(observer.emitters))
    for index in range(5):
        emitter.queue_event(FileModifiedEvent(helper.joinpath(f"queued-{index}")))
    wait_until(handler.entered.is_set)

    observer.stop()
    handler.gate.set()
    observer.join(5)

    assert watch.subscription.state is SubscriptionState.CANCELLED
    assert observer.event_queue.pending_count(watch.subscription) == 0
    # Only the event that already started being dispatched completed.
    assert len(handler.events) == 1


def test_resubscribe_after_invalidation(helper: Helper) -> None:
    old_handler = GatedHandler()
    helper.handlers.append(old_handler)
    observer = helper.new_observer(max_pending_events=LIMIT)
    old_watch = observer.schedule(old_handler, helper.tmp)
    old_handler.gate.clear()
    observer.start()

    make_files(helper)
    wait_until(lambda: old_watch.subscription.state is SubscriptionState.INVALIDATED)
    old_handler.gate.set()
    old_handler.wait_for_invalidation()
    wait_until(lambda: observer.event_queue.qsize() == 0)
    time.sleep(0.2)

    new_handler = helper.new_handler()
    old_event_count = len(old_handler.events)
    new_watch = observer.schedule(new_handler, helper.tmp)
    assert new_watch is not old_watch
    assert new_watch.subscription.state is SubscriptionState.NORMAL

    mkfile(helper.joinpath("after"))
    event = new_handler.wait_for(lambda event: isinstance(event, FileCreatedEvent))
    assert event.src_path == helper.joinpath("after")
    assert new_watch.subscription.state is SubscriptionState.NORMAL

    # Late events or notifications of the old subscription never reach the
    # new one, and the old handler receives nothing more.
    assert new_handler.events[0] is event
    assert not any(isinstance(item, SubscriptionInvalidatedEvent) for item in new_handler.events)
    time.sleep(0.1)
    assert len(old_handler.events) == old_event_count
    assert old_watch.subscription.state is SubscriptionState.INVALIDATED


def test_unschedule_and_resubscribe_from_notification(helper: Helper) -> None:
    observer = helper.new_observer(max_pending_events=LIMIT)
    new_handler = helper.new_handler()
    scheduled: dict[str, object] = {}

    class ReschedulingHandler(GatedHandler):
        def dispatch(self, event) -> None:
            super().dispatch(event)
            if isinstance(event, SubscriptionInvalidatedEvent) and "new_watch" not in scheduled:
                # Cancelling the invalidated subscription and subscribing again
                # to the same path must be allowed from that callback.
                observer.unschedule(event.watch)
                scheduled["new_watch"] = observer.schedule(new_handler, helper.tmp)

    handler = ReschedulingHandler()
    helper.handlers.append(handler)
    old_watch = observer.schedule(handler, helper.tmp)
    handler.gate.clear()
    observer.start()

    # Overflow the backlog while the dispatcher is held, so that the flood is
    # over before the notification callback resubscribes.
    make_files(helper)
    wait_until(lambda: old_watch.subscription.state is SubscriptionState.INVALIDATED)
    handler.gate.set()

    wait_until(lambda: "new_watch" in scheduled)
    new_watch = scheduled["new_watch"]
    assert new_watch is not old_watch
    assert old_watch.subscription.state is SubscriptionState.CANCELLED
    wait_until(lambda: observer.event_queue.qsize() == 0)
    time.sleep(0.2)

    assert new_watch.subscription.state is SubscriptionState.NORMAL
    mkfile(helper.joinpath("after"))
    event = new_handler.wait_for(lambda event: isinstance(event, FileCreatedEvent))
    assert event.src_path == helper.joinpath("after")

    # The old subscription stays cancelled and its notification is not
    # replayed to the new handler.
    assert old_watch.subscription.state is SubscriptionState.CANCELLED
    assert not any(isinstance(item, SubscriptionInvalidatedEvent) for item in new_handler.events)


def make_buffer() -> InotifyBuffer:
    """Build an :class:`InotifyBuffer` without starting its thread."""
    buffer = InotifyBuffer.__new__(InotifyBuffer)
    buffer.delay = 0.01
    buffer._queue = DelayedQueue(buffer.delay)  # noqa: SLF001
    return buffer


def make_inotify_event(mask: int, *, cookie: int = 0, name: bytes = b"", source: bytes = b"/root", wd: int = 1):
    return inotify_c.InotifyEvent(wd, mask, cookie, name, source)


def test_buffer_does_not_pair_moves_across_a_gap_in_one_batch() -> None:
    const = inotify_c.InotifyConstants()
    buffer = make_buffer()
    moved_from = make_inotify_event(const.IN_MOVED_FROM, cookie=42, name=b"old")
    overflow = make_inotify_event(const.IN_Q_OVERFLOW, source=b"/root", wd=-1)
    moved_to = make_inotify_event(const.IN_MOVED_TO, cookie=42, name=b"new")

    grouped = buffer._group_events([moved_from, overflow, moved_to])  # noqa: SLF001

    assert not any(isinstance(item, tuple) for item in grouped)
    assert [item is overflow for item in grouped].count(True) == 1
    assert sum(1 for item in grouped if isinstance(item, inotify_c.InotifyEvent)) == 3


def test_buffer_seals_a_pending_move_from_at_a_gap() -> None:
    const = inotify_c.InotifyConstants()
    buffer = make_buffer()
    pending_from = make_inotify_event(const.IN_MOVED_FROM, cookie=7, name=b"old")
    buffer._queue.put(pending_from, delay=True)  # noqa: SLF001

    overflow = make_inotify_event(const.IN_Q_OVERFLOW, source=b"/root", wd=-1)
    moved_to = make_inotify_event(const.IN_MOVED_TO, cookie=7, name=b"new")
    grouped = buffer._group_events([overflow, moved_to])  # noqa: SLF001

    assert not any(isinstance(item, tuple) for item in grouped)
    assert pending_from in grouped
    assert moved_to in grouped


def test_buffer_pairs_moves_without_a_gap() -> None:
    const = inotify_c.InotifyConstants()
    buffer = make_buffer()
    moved_from = make_inotify_event(const.IN_MOVED_FROM, cookie=3, name=b"old")
    moved_to = make_inotify_event(const.IN_MOVED_TO, cookie=3, name=b"new")

    (grouped,) = buffer._group_events([moved_from, moved_to])  # noqa: SLF001

    assert isinstance(grouped, tuple)
    assert grouped == (moved_from, moved_to)


def test_low_level_overflow_seals_the_move_pairing(helper: Helper) -> None:
    const = inotify_c.InotifyConstants()
    with fake_inotify() as inotify_fd:
        inotify = inotify_c.Inotify(os.fsencode(helper.tmp), report_queue_overflow=True)
        try:
            wd = inotify_fd.wds[0]
            inotify_fd.feed(
                struct_inotify(wd=wd, mask=const.IN_MOVED_FROM, cookie=5, length=16, name=b"old" + b"\0" * 13),
                struct_inotify(wd=-1, mask=const.IN_Q_OVERFLOW),
                struct_inotify(wd=wd, mask=const.IN_MOVED_TO, cookie=5, length=16, name=b"new" + b"\0" * 13),
            )

            events = inotify.read_events()

            assert any(event.is_queue_overflow for event in events)
            # The move bookkeeping did not cross the gap.
            assert inotify._moved_from_events == {}  # noqa: SLF001
        finally:
            inotify.close()


def test_kernel_queue_overflow_invalidates_subscription(helper: Helper) -> None:
    const = inotify_c.InotifyConstants()
    with fake_inotify() as inotify_fd:
        handler = helper.new_handler()
        observer = helper.new_observer(max_pending_events=LIMIT)
        watch = observer.schedule(handler, helper.tmp)
        observer.start()
        try:
            wait_until(lambda: bool(inotify_fd.wds))

            inotify_fd.feed(struct_inotify(wd=-1, mask=const.IN_Q_OVERFLOW))

            notification = handler.wait_for_invalidation()
            assert notification.reason is SubscriptionInvalidationReason.KERNEL_QUEUE_OVERFLOW
            assert notification.watch is watch

            wait_until(lambda: watch.subscription.state is SubscriptionState.INVALIDATED)
            assert watch.subscription.reason is notification.reason
        finally:
            helper.close()


def test_gap_prevents_a_move_from_pairing_across_it_at_the_observer(helper: Helper) -> None:
    const = inotify_c.InotifyConstants()
    with fake_inotify() as inotify_fd:
        handler = helper.new_handler()
        observer = helper.new_observer(max_pending_events=LIMIT)
        observer.schedule(handler, helper.tmp)
        observer.start()
        try:
            wait_until(lambda: bool(inotify_fd.wds))

            inotify_fd.feed(
                struct_inotify(
                    wd=inotify_fd.wds[0],
                    mask=const.IN_MOVED_FROM,
                    cookie=9,
                    length=16,
                    name=b"old" + b"\0" * 13,
                ),
                struct_inotify(wd=-1, mask=const.IN_Q_OVERFLOW),
            )

            handler.wait_for_invalidation()
            # No event of the two halves ever forms a move across the gap.
            time.sleep(0.2)
            assert not any(isinstance(event, FileMovedEvent) for event in handler.events)
        finally:
            helper.close()
