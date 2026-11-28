from __future__ import annotations

import contextlib
import queue
import threading
from collections import defaultdict, deque
from pathlib import Path
from typing import TYPE_CHECKING

from watchdog.events import SubscriptionInvalidatedEvent
from watchdog.observers.subscription import (
    Subscription,
    SubscriptionInvalidationReason,
    SubscriptionState,
)
from watchdog.utils import BaseThread
from watchdog.utils.bricks import SkipRepeatsQueue

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Any

    from watchdog.events import FileSystemEvent, FileSystemEventHandler

DEFAULT_EMITTER_TIMEOUT = 1.0  # in seconds
DEFAULT_OBSERVER_TIMEOUT = 1.0  # in seconds


def _subscription_for_item(item: object) -> Subscription | None:
    """Return the subscription an event-queue item belongs to, if any."""
    if isinstance(item, tuple) and len(item) == 2:
        return getattr(item[1], "subscription", None)
    return None


def _is_ordinary_item(item: object) -> bool:
    """Whether an event-queue item is a regular event subject to the backlog quota."""
    return not (isinstance(item, tuple) and len(item) == 2 and isinstance(item[0], SubscriptionInvalidatedEvent))


class EventQueue(SkipRepeatsQueue):
    """Thread-safe event queue based on a special queue that skips adding
    the same event (:class:`FileSystemEvent`) multiple times consecutively.
    Thus avoiding dispatching multiple event handling
    calls when multiple identical events are produced quicker than an observer
    can consume them.

    In addition to the regular queue API, it keeps track of the number of
    ordinary events still waiting for each subscription, and can discard the
    waiting items of a subscription when it is invalidated or cancelled.

    :param merge_repeats:
        ``True`` (default) to skip a put of the last item put.  ``False`` to
        keep every item, which is useful when the queue is inspected directly.
    """

    # Re-declare the attributes inherited from queue.Queue so that mypy can
    # use their types in this subclass.
    queue: deque[Any]
    unfinished_tasks: int
    _last_item: Any

    def __init__(self, maxsize: int = 0, *, merge_repeats: bool = True) -> None:
        self._merge_repeats = merge_repeats
        super().__init__(maxsize)

    def _init(self, maxsize: int) -> None:
        super()._init(maxsize)
        self._pending_by_subscription: dict[Subscription, int] = {}

    def put(self, item: Any, block: bool = True, timeout: float | None = None) -> None:  # noqa: FBT001,FBT002
        if self._merge_repeats:
            super().put(item, block, timeout)
        else:
            queue.Queue.put(self, item, block, timeout)

    def _put(self, item: Any) -> None:
        super()._put(item)
        subscription = _subscription_for_item(item)
        if subscription is not None and _is_ordinary_item(item):
            self._pending_by_subscription[subscription] = self._pending_by_subscription.get(subscription, 0) + 1

    def _get(self) -> Any:
        item = super()._get()
        self._forget_pending(item)
        return item

    def _forget_pending(self, item: object) -> None:
        subscription = _subscription_for_item(item)
        if subscription is None or not _is_ordinary_item(item):
            return
        pending = self._pending_by_subscription.get(subscription, 0) - 1
        if pending > 0:
            self._pending_by_subscription[subscription] = pending
        else:
            self._pending_by_subscription.pop(subscription, None)

    def pending_count(self, subscription: Subscription) -> int:
        """Number of ordinary events of ``subscription`` waiting to be dispatched.

        The item currently being dispatched is not counted.
        """
        with self.mutex:
            return self._pending_by_subscription.get(subscription, 0)

    def put_event(
        self,
        event: FileSystemEvent,
        watch: ObservedWatch,
        *,
        max_pending: int | None = None,
    ) -> bool:
        """Queue an event for a watch, optionally enforcing a backlog limit.

        The event is first merged with the previous item if it is an exact
        duplicate; only then is the number of waiting ordinary events compared
        with ``max_pending``.  The item being dispatched is not counted, so the
        producer never waits for the consumer.

        :return: ``False`` if queueing would exceed ``max_pending``, in which
            case nothing was queued.  ``True`` otherwise.
        """
        item = (event, watch)
        with self.mutex:
            subscription = watch.subscription
            if self._merge_repeats and self._last_item is not None and item == self._last_item:
                # Coalesced with the last queued item, nothing to add.
                return True
            if max_pending is not None and self._pending_by_subscription.get(subscription, 0) >= max_pending:
                return False
            self._put(item)
            self.unfinished_tasks += 1
            self.not_empty.notify()
            return True

    def put_notification(self, event: FileSystemEvent, watch: ObservedWatch) -> None:
        """Queue a notification, bypassing duplicate merging and backlog limits."""
        item = (event, watch)
        with self.mutex:
            self._put(item)
            self.unfinished_tasks += 1
            self.not_empty.notify()

    def discard(self, predicate: Callable[[Any], bool]) -> int:
        """Remove every waiting item matching ``predicate``.

        :return: The number of discarded items.
        """
        with self.mutex:
            if not any(predicate(item) for item in self.queue):
                return 0
            kept: deque[Any] = deque()
            discarded: list[Any] = []
            for item in self.queue:
                if predicate(item):
                    discarded.append(item)
                else:
                    kept.append(item)
            self.queue = kept
            self.unfinished_tasks = max(0, self.unfinished_tasks - len(discarded))
            if any(self._last_item is item for item in discarded):
                self._last_item = None
            for item in discarded:
                self._forget_pending(item)
            self.all_tasks_done.notify_all()
            self.not_full.notify_all()
            return len(discarded)

    def discard_subscription(self, subscription: Subscription, *, keep_notifications: bool = False) -> int:
        """Discard every waiting item of ``subscription``.

        :param keep_notifications:
            When ``True``, :class:`~watchdog.events.SubscriptionInvalidatedEvent`
            notifications are kept, so the invalidation can still be reported.
        """
        def predicate(item: object) -> bool:
            if _subscription_for_item(item) is not subscription:
                return False
            return not (
                keep_notifications and isinstance(item, tuple) and isinstance(item[0], SubscriptionInvalidatedEvent)
            )

        return self.discard(predicate)


class ObservedWatch:
    """An scheduled watch.

    :param path:
        Path string.
    :param recursive:
        ``True`` if watch is recursive; ``False`` otherwise.
    :param event_filter:
        Optional collection of :class:`watchdog.events.FileSystemEvent` to watch
    """

    def __init__(self, path: str | Path, *, recursive: bool, event_filter: list[type[FileSystemEvent]] | None = None):
        self._path = str(path) if isinstance(path, Path) else path
        self._is_recursive = recursive
        self._event_filter = frozenset(event_filter) if event_filter is not None else None
        self._subscription = Subscription()

    @property
    def subscription(self) -> Subscription:
        """The subscription created for this watch.

        Its state tells whether the events of this watch can be trusted, and
        if not, why.  A new :class:`ObservedWatch` always starts with a
        normal subscription.
        """
        return self._subscription

    @property
    def path(self) -> str:
        """The path that this watch monitors."""
        return self._path

    @property
    def is_recursive(self) -> bool:
        """Determines whether subdirectories are watched for the path."""
        return self._is_recursive

    @property
    def event_filter(self) -> frozenset[type[FileSystemEvent]] | None:
        """Collection of event types watched for the path"""
        return self._event_filter

    @property
    def key(self) -> tuple[str, bool, frozenset[type[FileSystemEvent]] | None]:
        return self.path, self.is_recursive, self.event_filter

    def __eq__(self, watch: object) -> bool:
        if not isinstance(watch, ObservedWatch):
            return NotImplemented
        return self.key == watch.key

    def __ne__(self, watch: object) -> bool:
        if not isinstance(watch, ObservedWatch):
            return NotImplemented
        return self.key != watch.key

    def __hash__(self) -> int:
        return hash(self.key)

    def __repr__(self) -> str:
        if self.event_filter is not None:
            event_filter_str = "|".join(sorted(_cls.__name__ for _cls in self.event_filter))
            event_filter_str = f", event_filter={event_filter_str}"
        else:
            event_filter_str = ""
        return f"<{type(self).__name__}: path={self.path!r}, is_recursive={self.is_recursive}{event_filter_str}>"


# Observer classes
class EventEmitter(BaseThread):
    """Producer thread base class subclassed by event emitters
    that generate events and populate a queue with them.

    :param event_queue:
        The event queue to populate with generated events.
    :type event_queue:
        :class:`watchdog.events.EventQueue`
    :param watch:
        The watch to observe and produce events for.
    :type watch:
        :class:`ObservedWatch`
    :param timeout:
        Timeout (in seconds) between successive attempts at reading events.
    :type timeout:
        ``float``
    :param event_filter:
        Collection of event types to emit, or None for no filtering (default).
    :type event_filter:
        Iterable[:class:`watchdog.events.FileSystemEvent`] | None
    """

    def __init__(
        self,
        event_queue: EventQueue,
        watch: ObservedWatch,
        *,
        timeout: float = DEFAULT_EMITTER_TIMEOUT,
        event_filter: list[type[FileSystemEvent]] | None = None,
        max_pending_events: int | None = None,
    ) -> None:
        super().__init__()
        self._event_queue = event_queue
        self._watch = watch
        self._timeout = timeout
        self._event_filter = frozenset(event_filter) if event_filter is not None else None
        self._max_pending_events = max_pending_events

    @property
    def timeout(self) -> float:
        """Blocking timeout for reading events."""
        return self._timeout

    @property
    def watch(self) -> ObservedWatch:
        """The watch associated with this emitter."""
        return self._watch

    @property
    def max_pending_events(self) -> int | None:
        """Maximum number of events waiting to be dispatched for this watch.

        ``None`` means the backlog is unbounded, which is the historical
        behavior.  When set, the emitter is invalidated instead of waiting
        for the consumer.
        """
        return self._max_pending_events

    def is_event_filtered(self, event: FileSystemEvent) -> bool:
        """Whether ``event`` is rejected by the watch ``event_filter``."""
        return self._event_filter is not None and not any(isinstance(event, cls) for cls in self._event_filter)

    def _put_event_unbounded(self, event: FileSystemEvent) -> None:
        """Queue an event for a queue that does not support the backlog limit.

        Plain :class:`queue.Queue` objects are also accepted as event queues;
        they keep the historical unbounded behavior.
        """
        self._event_queue.put((event, self.watch))

    def queue_event(self, event: FileSystemEvent) -> None:
        """Queues a single event.

        When a backlog limit is configured and the event does not fit, the
        subscription is invalidated and the event is dropped; see
        :attr:`max_pending_events`.

        :param event:
            Event to be queued.
        :type event:
            An instance of :class:`watchdog.events.FileSystemEvent`
            or a subclass.
        """
        if self.is_event_filtered(event):
            return
        if not self.watch.subscription.is_normal:
            # The subscription can no longer be trusted: it must not emit
            # further ordinary events.
            return
        if not isinstance(self._event_queue, EventQueue):
            self._put_event_unbounded(event)
            return
        if not self._event_queue.put_event(event, self.watch, max_pending=self._max_pending_events):
            self._invalidate(SubscriptionInvalidationReason.PENDING_EVENTS_LIMIT_EXCEEDED)

    def notify_subscription_invalidated(
        self,
        reason: SubscriptionInvalidationReason | None = None,
    ) -> bool:
        """Send a :class:`~watchdog.events.SubscriptionInvalidatedEvent`.

        The notification bypasses type filtering and the backlog limit.  It is
        only sent if this emitter performed the invalidation transition, so a
        given subscription gets at most one notification.

        :return: ``True`` if the notification was sent.
        """
        subscription = self.watch.subscription
        if reason is not None and subscription.state is not SubscriptionState.INVALIDATED:
            subscription.invalidate(reason)
        if not subscription.is_invalidated:
            return False
        if reason is None:
            reason = subscription.reason
        event = SubscriptionInvalidatedEvent(self.watch.path, reason=reason, watch=self.watch)
        if isinstance(self._event_queue, EventQueue):
            self._event_queue.put_notification(event, self.watch)
        else:
            self._event_queue.put((event, self.watch))
        return True

    def _invalidate(self, reason: SubscriptionInvalidationReason) -> bool:
        """Invalidate the subscription if it is still normal."""
        return self.watch.subscription.invalidate(reason)

    def queue_events(self, timeout: float) -> None:
        """Override this method to populate the event queue with events
        per interval period.

        :param timeout:
            Timeout (in seconds) between successive attempts at
            reading events.
        :type timeout:
            ``float``
        """

    def run(self) -> None:
        while self.should_keep_running():
            self.queue_events(self.timeout)


class EventDispatcher(BaseThread):
    """Consumer thread base class subclassed by event observer threads
    that dispatch events from an event queue to appropriate event handlers.

    :param timeout:
        Timeout value (in seconds) passed to emitters
        constructions in the child class BaseObserver.
    :type timeout:
        ``float``
    """

    stop_event = object()
    """Event inserted into the queue to signal a requested stop."""

    def __init__(self, *, timeout: float = DEFAULT_OBSERVER_TIMEOUT) -> None:
        super().__init__()
        self._event_queue = EventQueue()
        self._timeout = timeout

    @property
    def timeout(self) -> float:
        """Timeout value to construct emitters with."""
        return self._timeout

    def stop(self) -> None:
        BaseThread.stop(self)
        with contextlib.suppress(queue.Full):
            self.event_queue.put_nowait(EventDispatcher.stop_event)

    @property
    def event_queue(self) -> EventQueue:
        """The event queue which is populated with file system events
        by emitters and from which events are dispatched by a dispatcher
        thread.
        """
        return self._event_queue

    def dispatch_events(self, event_queue: EventQueue) -> None:
        """Override this method to consume events from an event queue, blocking
        on the queue for the specified timeout before raising :class:`queue.Empty`.

        :param event_queue:
            Event queue to populate with one set of events.
        :type event_queue:
            :class:`EventQueue`
        :raises:
            :class:`queue.Empty`
        """

    def run(self) -> None:
        while self.should_keep_running():
            try:
                self.dispatch_events(self.event_queue)
            except queue.Empty:
                continue


class BaseObserver(EventDispatcher):
    """Base observer."""

    def __init__(self, emitter_class: type[EventEmitter], *, timeout: float = DEFAULT_OBSERVER_TIMEOUT) -> None:
        super().__init__(timeout=timeout)
        self._emitter_class = emitter_class
        self._lock = threading.RLock()
        self._watches: dict[int, ObservedWatch] = {}
        # Handlers are keyed by subscription identity: two watches with the
        # same path are equal, but a replaced subscription must not inherit
        # the handlers of the previous one.
        self._handlers: defaultdict[int, set[FileSystemEventHandler]] = defaultdict(set)
        self._emitters: set[EventEmitter] = set()
        # Watches are unique per subscription: two watches with the same path
        # are equal, but only the one currently scheduled receives events.
        self._emitter_for_watch: dict[int, EventEmitter] = {}
        # Keep scheduled watches alive so their subscription state can be
        # queried even if the application drops its reference.
        self._scheduled_watches: dict[int, ObservedWatch] = {}

    def _create_emitter(
        self,
        watch: ObservedWatch,
        event_filter: list[type[FileSystemEvent]] | None,
    ) -> EventEmitter:
        return self._emitter_class(self.event_queue, watch, timeout=self.timeout, event_filter=event_filter)

    def _add_emitter(self, emitter: EventEmitter) -> None:
        self._emitter_for_watch[id(emitter.watch)] = emitter
        self._emitters.add(emitter)

    def _find_emitter(self, watch: ObservedWatch) -> EventEmitter | None:
        """Return the emitter of the scheduled watch equal to ``watch``."""
        for emitter in self._emitters:
            if emitter.watch == watch:
                return emitter
        return None

    def _remove_emitter(self, emitter: EventEmitter) -> None:
        self._emitter_for_watch.pop(id(emitter.watch), None)
        self._emitters.discard(emitter)
        emitter.stop()
        with contextlib.suppress(RuntimeError):
            emitter.join()

    def _clear_emitters(self) -> None:
        for emitter in self._emitters:
            emitter.watch.subscription.cancel()
        for emitter in self._emitters:
            emitter.stop()
        for emitter in self._emitters:
            with contextlib.suppress(RuntimeError):
                emitter.join()
        self._emitters.clear()
        self._emitter_for_watch.clear()

    def _add_handler_for_watch(self, event_handler: FileSystemEventHandler, watch: ObservedWatch) -> None:
        self._handlers[id(watch)].add(event_handler)

    def _remove_handlers_for_watch(self, watch: ObservedWatch) -> None:
        del self._handlers[id(watch)]

    @property
    def emitters(self) -> set[EventEmitter]:
        """Returns event emitter created by this observer."""
        return self._emitters

    def start(self) -> None:
        for emitter in self._emitters.copy():
            try:
                emitter.start()
            except Exception:
                self._remove_emitter(emitter)
                raise
        super().start()

    def schedule(
        self,
        event_handler: FileSystemEventHandler,
        path: str,
        *,
        recursive: bool = False,
        event_filter: list[type[FileSystemEvent]] | None = None,
    ) -> ObservedWatch:
        """Schedules watching a path and calls appropriate methods specified
        in the given event handler in response to file system events.

        :param event_handler:
            An event handler instance that has appropriate event handling
            methods which will be called by the observer in response to
            file system events.
        :type event_handler:
            :class:`watchdog.events.FileSystemEventHandler` or a subclass
        :param path:
            Directory path that will be monitored.
        :type path:
            ``str``
        :param recursive:
            ``True`` if events will be emitted for sub-directories
            traversed recursively; ``False`` otherwise.
        :type recursive:
            ``bool``
        :param event_filter:
            Collection of event types to emit, or None for no filtering (default).
        :type event_filter:
            Iterable[:class:`watchdog.events.FileSystemEvent`] | None
        :return:
            An :class:`ObservedWatch` object instance representing
            a watch.
        """
        with self._lock:
            existing = self._find_emitter(ObservedWatch(path, recursive=recursive, event_filter=event_filter))
            if existing is not None and existing.watch.subscription.is_normal:
                # Reuse the emitter (and its subscription) already watching
                # this path, as before.
                watch = existing.watch
            else:
                if existing is not None:
                    # The previous subscription is invalidated or cancelled: it
                    # cannot be revived, start a fresh one.  Its state is kept
                    # so the application can still tell why it ended, but its
                    # handlers and pending items are dropped.
                    previous = existing.watch
                    self._remove_emitter(existing)
                    self._handlers.pop(id(previous), None)
                    self._watches.pop(id(previous), None)
                    self._scheduled_watches.pop(id(previous), None)
                    self.event_queue.discard_subscription(previous.subscription)
                watch = ObservedWatch(path, recursive=recursive, event_filter=event_filter)
                self._start_emitter(watch, event_filter)
            self._add_handler_for_watch(event_handler, watch)
            self._watches[id(watch)] = watch
            self._scheduled_watches[id(watch)] = watch
        return watch

    def _start_emitter(
        self,
        watch: ObservedWatch,
        event_filter: list[type[FileSystemEvent]] | None,
    ) -> None:
        emitter = self._create_emitter(watch, event_filter)
        if self.is_alive():
            try:
                emitter.start()
            except Exception:
                watch.subscription.cancel()
                raise
        self._add_emitter(emitter)

    def add_handler_for_watch(self, event_handler: FileSystemEventHandler, watch: ObservedWatch) -> None:
        """Adds a handler for the given watch.

        :param event_handler:
            An event handler instance that has appropriate event handling
            methods which will be called by the observer in response to
            file system events.
        :type event_handler:
            :class:`watchdog.events.FileSystemEventHandler` or a subclass
        :param watch:
            The watch to add a handler for.
        :type watch:
            An instance of :class:`ObservedWatch` or a subclass of
            :class:`ObservedWatch`
        """
        with self._lock:
            self._add_handler_for_watch(event_handler, watch)

    def remove_handler_for_watch(self, event_handler: FileSystemEventHandler, watch: ObservedWatch) -> None:
        """Removes a handler for the given watch.

        :param event_handler:
            An event handler instance that has appropriate event handling
            methods which will be called by the observer in response to
            file system events.
        :type event_handler:
            :class:`watchdog.events.FileSystemEventHandler` or a subclass
        :param watch:
            The watch to remove a handler for.
        :type watch:
            An instance of :class:`ObservedWatch` or a subclass of
            :class:`ObservedWatch`
        """
        with self._lock:
            self._handlers[id(watch)].remove(event_handler)

    def unschedule(self, watch: ObservedWatch) -> None:
        """Unschedules a watch.

        The subscription of the watch is cancelled, and its events still
        waiting for dispatch are discarded.  An event that already started
        being dispatched may still complete.

        :param watch:
            The watch to unschedule.
        :type watch:
            An instance of :class:`ObservedWatch` or a subclass of
            :class:`ObservedWatch`
        """
        with self._lock:
            emitter = self._emitter_for_watch[id(watch)]
            watch.subscription.cancel()
            self._handlers.pop(id(watch), None)
            self._remove_emitter(emitter)
            self._watches.pop(id(watch), None)
            self._scheduled_watches.pop(id(watch), None)
            self.event_queue.discard_subscription(watch.subscription)

    def unschedule_all(self) -> None:
        """Unschedules all watches and detaches all associated event handlers."""
        with self._lock:
            for watch in self._watches.values():
                watch.subscription.cancel()
                self.event_queue.discard_subscription(watch.subscription)
            self._handlers.clear()
            self._clear_emitters()
            self._watches.clear()
            self._scheduled_watches.clear()

    def on_thread_stop(self) -> None:
        self.unschedule_all()

    def dispatch_events(self, event_queue: EventQueue) -> None:
        entry = event_queue.get(block=True)
        if entry is EventDispatcher.stop_event:
            return

        event, watch = entry

        with self._lock:
            is_notification = isinstance(event, SubscriptionInvalidatedEvent)
            if not is_notification:
                if not watch.subscription.is_normal:
                    # The subscription was invalidated (its ordinary events were
                    # discarded) or cancelled after this item started waiting.
                    event_queue.task_done()
                    return
                registered = self._scheduled_watches.get(id(watch))
                if registered is not watch:
                    # The subscription was replaced by a new one for the same
                    # path: the late event must not reach the new handlers.
                    event_queue.task_done()
                    return
            # To allow unschedule/stop and safe removal of event handlers
            # within event handlers itself, check if the handler is still
            # registered after every dispatch.
            handlers = self._handlers.get(id(watch), set())
            for handler in handlers.copy():
                # Re-check: unscheduling or stopping from a handler must
                # prevent the remaining handlers from being called.
                current = self._handlers.get(id(watch))
                if current is not None and handler in current:
                    handler.dispatch(event)
        event_queue.task_done()
