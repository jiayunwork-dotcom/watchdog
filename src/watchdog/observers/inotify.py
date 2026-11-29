""":module: watchdog.observers.inotify
:synopsis: ``inotify(7)`` based emitter implementation.
:author: Sebastien Martini <seb@dbzteam.org>
:author: Luke McCarthy <luke@iogopro.co.uk>
:author: yesudeep@google.com (Yesudeep Mangalapilly)
:author: Tim Cuthbertson <tim+github@gfxmonk.net>
:author: contact@tiger-222.fr (Mickaël Schoentgen)
:platforms: Linux 2.6.13+.

.. ADMONITION:: About system requirements

    Recommended minimum kernel version: 2.6.25.

    Quote from the inotify(7) man page:

        "Inotify was merged into the 2.6.13 Linux kernel. The required library
        interfaces were added to glibc in version 2.4. (IN_DONT_FOLLOW,
        IN_MASK_ADD, and IN_ONLYDIR were only added in version 2.5.)"

    Therefore, you must ensure the system is running at least these versions
    appropriate libraries and the kernel.

.. ADMONITION:: About recursiveness, event order, and event coalescing

    Quote from the inotify(7) man page:

        If successive output inotify events produced on the inotify file
        descriptor are identical (same wd, mask, cookie, and name) then they
        are coalesced into a single event if the older event has not yet been
        read (but see BUGS).

        The events returned by reading from an inotify file descriptor form
        an ordered queue. Thus, for example, it is guaranteed that when
        renaming from one directory to another, events will be produced in
        the correct order on the inotify file descriptor.

        ...

        Inotify monitoring of directories is not recursive: to monitor
        subdirectories under a directory, additional watches must be created.

    This emitter implementation therefore automatically adds watches for
    sub-directories if running in recursive mode.

.. ADMONITION:: About consecutive directory moves

    Renaming a watched directory produces one ordinary
    :class:`~watchdog.events.DirMovedEvent` for the directory itself, plus one
    synthetic move event (``is_synthetic=True``) for every file or
    sub-directory that moved along with it. When a directory is renamed twice
    in quick succession, for example ``A`` to ``B`` and then ``B`` to ``C``,
    each rename keeps its own pair of paths: the synthetic events of the first
    rename report ``A`` to ``B`` and those of the second report ``B`` to
    ``C``, even if both renames happen before the first events are read. The
    whole synthetic batch of a rename is delivered before the next rename's
    events, and the relative path of each descendant inside the moved
    directory is preserved.

    Entries created between two renames are reported at the path they had when
    the operation happened and only follow later renames; entries deleted in
    between no longer appear in later move reports. Non-recursive watches and
    moves whose other end is outside the watched tree keep reporting plain
    creation or deletion events, as before.

.. ADMONITION:: About bounded subscriptions

    By default the observer only reads events and never drops or flaws any of
    them silently: the backlog is unbounded, exactly as before.

    Passing ``max_pending_events`` to :class:`InotifyObserver` enables a
    bounded mode where the application learns when a subscription can no
    longer be trusted, for instance because events were lost::

        from watchdog.events import FileSystemEventHandler, SubscriptionInvalidatedEvent
        from watchdog.observers import inotify

        class Handler(FileSystemEventHandler):
            def on_subscription_invalidated(self, event):
                # Events were lost: rescan the watched directory, then
                # subscribe again.  The subscription is terminal.
                watch = event.watch
                observer.unschedule(watch)
                rescan(watch.path)
                observer.schedule(self, watch.path, recursive=watch.is_recursive)

        observer = inotify.InotifyObserver(max_pending_events=10_000)
        watch = observer.schedule(Handler(), "/etc", recursive=True)
        observer.start()

    The outcome of a subscription can also be queried at any time::

        watch.subscription.state   # SubscriptionState.NORMAL / INVALIDATED / CANCELLED
        watch.subscription.reason  # SubscriptionInvalidationReason, or None

    See :class:`InotifyObserver` for the exact semantics.

Some extremely useful articles and documentation:

.. _inotify FAQ: http://inotify.aiken.cz/?section=inotify&page=faq&lang=en
.. _intro to inotify: http://www.linuxjournal.com/article/8478

"""

from __future__ import annotations

import logging
import os
import threading
from typing import TYPE_CHECKING

from watchdog.events import (
    DirCreatedEvent,
    DirDeletedEvent,
    DirModifiedEvent,
    DirMovedEvent,
    FileClosedEvent,
    FileClosedNoWriteEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
    FileOpenedEvent,
    FileSystemEvent,
    generate_sub_created_events,
    generate_sub_moved_events,
)
from watchdog.observers.api import (
    DEFAULT_EMITTER_TIMEOUT,
    DEFAULT_OBSERVER_TIMEOUT,
    BaseObserver,
    EventEmitter,
    EventQueue,
)
from watchdog.observers.inotify_buffer import InotifyBuffer, InotifyMoveEvent
from watchdog.observers.inotify_c import InotifyConstants
from watchdog.observers.subscription import SubscriptionInvalidationReason

if TYPE_CHECKING:
    from watchdog.observers.api import ObservedWatch

logger = logging.getLogger(__name__)


class InotifyEmitter(EventEmitter):
    """inotify(7)-based event emitter.

    :param event_queue:
        The event queue to fill with events.
    :param watch:
        A watch object representing the directory to monitor.
    :type watch:
        :class:`watchdog.observers.api.ObservedWatch`
    :param timeout:
        Read events blocking timeout (in seconds).
    :type timeout:
        ``float``
    :param event_filter:
        Collection of event types to emit, or None for no filtering (default).
    :type event_filter:
        Iterable[:class:`watchdog.events.FileSystemEvent`] | None
    :param max_pending_events:
        Maximum number of events that may wait for dispatch for this watch.
        When ``None`` (default) the backlog is unbounded.  Otherwise the
        subscription is invalidated as soon as the next event would exceed
        the limit, instead of waiting for the consumer.
    :type max_pending_events:
        ``int`` | None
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
        super().__init__(
            event_queue,
            watch,
            timeout=timeout,
            event_filter=event_filter,
            max_pending_events=max_pending_events,
        )
        self._lock = threading.Lock()
        self._close_lock = threading.Lock()
        self._inotify: InotifyBuffer | None = None
        self._subscription_invalidated = False

    def on_thread_start(self) -> None:
        path = os.fsencode(self.watch.path)
        event_mask = self.get_event_mask_from_filter()
        self._inotify = InotifyBuffer(
            path,
            recursive=self.watch.is_recursive,
            event_mask=event_mask,
            report_queue_overflow=self._max_pending_events is not None,
        )

    def on_thread_stop(self) -> None:
        # Do not take self._lock here: the emitter thread may be blocked in
        # read_event() while holding it.
        with self._close_lock:
            if self._inotify:
                buffer, self._inotify = self._inotify, None
                buffer.close()

    def run(self) -> None:
        while self.should_keep_running() and self.watch.subscription.is_normal:
            self.queue_events(self.timeout)
        self._finish_invalidated_subscription()

    def _finish_invalidated_subscription(self) -> None:
        """Notify an invalidation and release the inotify resources.

        Ordinary events of the subscription that are still waiting for
        dispatch are discarded; the event currently being dispatched is left
        alone.
        """
        subscription = self.watch.subscription
        if not subscription.is_invalidated:
            return
        if not self._subscription_invalidated:
            self._subscription_invalidated = True
            if isinstance(self._event_queue, EventQueue):
                self._event_queue.discard_subscription(subscription, keep_notifications=True)
            self.notify_subscription_invalidated()
        if self._inotify is not None:
            self.on_thread_stop()

    def queue_events(self, timeout: float, *, full_events: bool = False) -> None:
        # If "full_events" is true, then the method will report unmatched move events as separate events
        # This behavior is by default only called by a InotifyFullEmitter
        if self._inotify is None:
            logger.error("InotifyEmitter.queue_events() called when the thread is inactive")
            return
        with self._lock:
            if self._inotify is None:
                logger.error("InotifyEmitter.queue_events() called when the thread is inactive")
                return
            event = self._inotify.read_event()
            if event is None:
                return

            if not isinstance(event, tuple) and event.is_queue_overflow:
                # The kernel dropped events: this subscription can no longer
                # be trusted.  Stop reading and let run() report it.
                self._invalidate(SubscriptionInvalidationReason.KERNEL_QUEUE_OVERFLOW)
                return

            cls: type[FileSystemEvent]
            if isinstance(event, tuple):
                move_from, move_to = event
                src_path = self._decode_path(move_from.src_path)
                dest_path = self._decode_path(move_to.src_path)
                cls = DirMovedEvent if move_from.is_directory else FileMovedEvent
                self.queue_event(cls(src_path, dest_path))
                self.queue_event(DirModifiedEvent(os.path.dirname(src_path)))
                self.queue_event(DirModifiedEvent(os.path.dirname(dest_path)))
                if move_from.is_directory and self.watch.is_recursive:
                    self._queue_sub_moved_events(event, src_path, dest_path)
                return

            src_path = self._decode_path(event.src_path)
            if event.is_moved_to:
                if full_events:
                    cls = DirMovedEvent if event.is_directory else FileMovedEvent
                    self.queue_event(cls("", src_path))
                else:
                    cls = DirCreatedEvent if event.is_directory else FileCreatedEvent
                    self.queue_event(cls(src_path))
                self.queue_event(DirModifiedEvent(os.path.dirname(src_path)))
                if event.is_directory and self.watch.is_recursive:
                    for sub_created_event in generate_sub_created_events(src_path):
                        self.queue_event(sub_created_event)
            elif event.is_attrib or event.is_modify:
                cls = DirModifiedEvent if event.is_directory else FileModifiedEvent
                self.queue_event(cls(src_path))
            elif event.is_delete or (event.is_moved_from and not full_events):
                cls = DirDeletedEvent if event.is_directory else FileDeletedEvent
                self.queue_event(cls(src_path))
                self.queue_event(DirModifiedEvent(os.path.dirname(src_path)))
            elif event.is_moved_from and full_events:
                cls = DirMovedEvent if event.is_directory else FileMovedEvent
                self.queue_event(cls(src_path, ""))
                self.queue_event(DirModifiedEvent(os.path.dirname(src_path)))
            elif event.is_create:
                cls = DirCreatedEvent if event.is_directory else FileCreatedEvent
                self.queue_event(cls(src_path))
                self.queue_event(DirModifiedEvent(os.path.dirname(src_path)))
            elif event.is_delete_self and src_path == self.watch.path:
                cls = DirDeletedEvent if event.is_directory else FileDeletedEvent
                self.queue_event(cls(src_path))
                self.stop()
            elif not event.is_directory:
                if event.is_open:
                    cls = FileOpenedEvent
                    self.queue_event(cls(src_path))
                elif event.is_close_write:
                    cls = FileClosedEvent
                    self.queue_event(cls(src_path))
                    self.queue_event(DirModifiedEvent(os.path.dirname(src_path)))
                elif event.is_close_nowrite:
                    cls = FileClosedNoWriteEvent
                    self.queue_event(cls(src_path))

    def _queue_sub_moved_events(
        self,
        event: InotifyMoveEvent,
        src_dir_path: bytes | str,
        dest_dir_path: bytes | str,
    ) -> None:
        """Queue the synthetic move events of a moved directory's descendants.

        The descendant set is the one the low-level layer captured for this
        exact move, so a second rename before delivery cannot make the first
        move look like it started from the intermediate path. Falls back to
        scanning the destination only when the bookkeeping is unavailable
        (non-paired moves never reach this branch).
        """
        bookkeeping = event.bookkeeping
        if bookkeeping is None:
            for sub_moved_event in generate_sub_moved_events(src_dir_path, dest_dir_path):
                self.queue_event(sub_moved_event)
            return

        watch_is_bytes = isinstance(self.watch.path, bytes)
        for descendant_src, is_directory in bookkeeping.descendants:
            relative = os.path.relpath(descendant_src, bookkeeping.src_path)
            sub_src: bytes | str = descendant_src
            sub_dest: bytes | str = os.path.join(event.moved_to.src_path, relative)
            if not watch_is_bytes:
                sub_src = os.fsdecode(descendant_src)
                sub_dest = os.fsdecode(sub_dest)
            cls = DirMovedEvent if is_directory else FileMovedEvent
            self.queue_event(cls(sub_src, sub_dest, is_synthetic=True))

    def _decode_path(self, path: bytes | str) -> bytes | str:
        """Decode path only if unicode string was passed to this emitter."""
        return path if isinstance(self.watch.path, bytes) else os.fsdecode(path)

    def get_event_mask_from_filter(self) -> int | None:
        """Optimization: Only include events we are filtering in inotify call."""
        if self._event_filter is None:
            return None

        # Always listen to delete self
        event_mask = InotifyConstants.IN_DELETE_SELF

        for cls in self._event_filter:
            if cls in {DirMovedEvent, FileMovedEvent}:
                event_mask |= InotifyConstants.IN_MOVE
            elif cls in {DirCreatedEvent, FileCreatedEvent}:
                event_mask |= InotifyConstants.IN_MOVE | InotifyConstants.IN_CREATE
            elif cls is DirModifiedEvent:
                event_mask |= (
                    InotifyConstants.IN_MOVE
                    | InotifyConstants.IN_ATTRIB
                    | InotifyConstants.IN_MODIFY
                    | InotifyConstants.IN_CREATE
                    | InotifyConstants.IN_CLOSE_WRITE
                )
            elif cls is FileModifiedEvent:
                event_mask |= InotifyConstants.IN_ATTRIB | InotifyConstants.IN_MODIFY
            elif cls in {DirDeletedEvent, FileDeletedEvent}:
                event_mask |= InotifyConstants.IN_DELETE
            elif cls is FileClosedEvent:
                event_mask |= InotifyConstants.IN_CLOSE_WRITE
            elif cls is FileClosedNoWriteEvent:
                event_mask |= InotifyConstants.IN_CLOSE_NOWRITE
            elif cls is FileOpenedEvent:
                event_mask |= InotifyConstants.IN_OPEN

        return event_mask


class InotifyFullEmitter(InotifyEmitter):
    """inotify(7)-based event emitter. By default this class produces move events even if they are not matched
    Such move events will have a ``None`` value for the unmatched part.
    """

    def queue_events(self, timeout: float, *, events: bool = True) -> None:  # type: ignore[override]
        super().queue_events(timeout, full_events=events)


class InotifyObserver(BaseObserver):
    """Observer thread that schedules watching directories and dispatches
    calls to event handlers.

    :param timeout:
        Timeout value (in seconds) passed to emitters.
    :type timeout:
        ``float``
    :param generate_full_events:
        ``True`` to report unmatched move events as separate events, with an
        empty source or destination path; ``False`` otherwise.
    :type generate_full_events:
        ``bool``
    :param max_pending_events:
        Optional maximum number of events that may wait to be dispatched for
        a subscription.  Must be a positive integer, or ``None`` (default) for
        an unbounded backlog.

        When set, the backlog is bounded: events are still filtered and
        consecutive duplicates are still merged, then the number of events
        waiting for dispatch is compared with the limit.  The event currently
        being dispatched does not count.  If the next event does not fit, the
        subscription of the watch is invalidated immediately instead of
        waiting for the consumer; events already queued for that subscription
        are discarded, while the one being dispatched may complete.  A kernel
        inotify queue overflow also invalidates the subscription.

        The invalidation is reported once, through a
        :class:`watchdog.events.SubscriptionInvalidatedEvent` delivered to the
        handlers of the watch, regardless of the watch ``event_filter`` and of
        the backlog limit.  The state of the subscription can also be queried
        with :attr:`watchdog.observers.api.ObservedWatch.subscription`.

        Applications should rescan the watched directory and
        :meth:`~watchdog.observers.api.BaseObserver.schedule` a new
        subscription for it.  A rescheduled subscription starts normal and
        does not receive the late events or notifications of the previous one.
        Other subscriptions are unaffected.
    :type max_pending_events:
        ``int`` | None
    """

    def __init__(
        self,
        *,
        timeout: float = DEFAULT_OBSERVER_TIMEOUT,
        generate_full_events: bool = False,
        max_pending_events: int | None = None,
    ) -> None:
        if max_pending_events is not None and (
            isinstance(max_pending_events, bool)
            or not isinstance(max_pending_events, int)
            or max_pending_events <= 0
        ):
            error = f"max_pending_events must be a positive integer or None, not {max_pending_events!r}"
            raise ValueError(error)
        cls = InotifyFullEmitter if generate_full_events else InotifyEmitter
        super().__init__(cls, timeout=timeout)
        self._max_pending_events = max_pending_events

    @property
    def max_pending_events(self) -> int | None:
        """The configured backlog limit, or ``None`` when unbounded."""
        return self._max_pending_events

    def _create_emitter(
        self,
        watch: ObservedWatch,
        event_filter: list[type[FileSystemEvent]] | None,
    ) -> EventEmitter:
        return self._emitter_class(
            self.event_queue,
            watch,
            timeout=self.timeout,
            event_filter=event_filter,
            max_pending_events=self._max_pending_events,
        )
