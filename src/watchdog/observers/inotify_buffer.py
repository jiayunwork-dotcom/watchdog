""":module: watchdog.observers.inotify_buffer
:synopsis: A wrapper for ``Inotify``.
:author: thomas.amland@gmail.com (Thomas Amland)
:author: contact@tiger-222.fr (Mickaël Schoentgen)
:platforms: linux
"""

from __future__ import annotations

import logging

from watchdog.observers.inotify_c import Inotify, InotifyEvent, MoveBookkeeping
from watchdog.utils import BaseThread
from watchdog.utils.delayed_queue import DelayedQueue

logger = logging.getLogger(__name__)


class InotifyMoveEvent(tuple):  # noqa: SLOT001
    """A paired ``IN_MOVED_FROM``/``IN_MOVED_TO`` move.

    Behaves exactly like the ``(moved_from, moved_to)`` tuple the buffer used
    to emit, but additionally carries the bookkeeping computed for this exact
    move: the descendants that moved along with a directory and their
    directory/file nature. The emitter turns it into synthetic move events, so
    the descendants stay attributed to this move even if the directory is
    renamed again before the pair is delivered.
    """

    moved_from: InotifyEvent
    moved_to: InotifyEvent
    bookkeeping: MoveBookkeeping | None

    def __new__(  # noqa: PYI034
        cls,
        moved_from: InotifyEvent,
        moved_to: InotifyEvent,
        bookkeeping: MoveBookkeeping | None = None,
    ) -> InotifyMoveEvent:
        instance = super().__new__(cls, (moved_from, moved_to))
        instance.moved_from = moved_from
        instance.moved_to = moved_to
        instance.bookkeeping = bookkeeping
        return instance


def _is_unmatched_moved_from(event: InotifyEvent | InotifyMoveEvent) -> bool:
    return not isinstance(event, tuple) and event.is_moved_from and not event.is_move_self


def _unmatched_moved_from(
    events: list[InotifyEvent | InotifyMoveEvent],
) -> list[InotifyEvent]:
    result: list[InotifyEvent] = []
    for event in events:
        if _is_unmatched_moved_from(event):
            assert isinstance(event, InotifyEvent)
            result.append(event)
    return result


class InotifyBuffer(BaseThread):
    """A wrapper for `Inotify` that holds events for `delay` seconds. During
    this time, IN_MOVED_FROM and IN_MOVED_TO events are paired.
    """

    delay = 0.5

    def __init__(
        self,
        path: bytes,
        *,
        recursive: bool = False,
        event_mask: int | None = None,
        report_queue_overflow: bool = False,
    ) -> None:
        super().__init__()
        # XXX: Remove quotes after Python 3.9 drop
        self._queue = DelayedQueue["InotifyEvent | InotifyMoveEvent"](self.delay)
        self._inotify = Inotify(
            path,
            recursive=recursive,
            event_mask=event_mask,
            report_queue_overflow=report_queue_overflow,
        )
        self._report_queue_overflow = report_queue_overflow
        self.start()

    def read_event(self) -> InotifyEvent | InotifyMoveEvent | None:
        """Returns a single event or a :class:`InotifyMoveEvent` for a paired
        move event. If this buffer has been closed, immediately return None.
        """
        return self._queue.get()

    def on_thread_stop(self) -> None:
        self._inotify.close()
        self._queue.close()

    def close(self) -> None:
        self.stop()
        self.join()

    def _group_events(
        self,
        event_list: list[InotifyEvent],
        sealed_moved_from: list[InotifyEvent] | None = None,
    ) -> list[InotifyEvent | InotifyMoveEvent]:
        """Group any matching move events"""
        grouped: list[InotifyEvent | InotifyMoveEvent] = []
        sealed_ids: set[int] = set()
        for inotify_event in event_list:
            logger.debug("in-event %s", inotify_event)

            if inotify_event.is_queue_overflow:
                # The kernel dropped events.  This is a gap boundary: a move
                # whose two halves are on opposite sides of it must not be
                # paired.  Release the unmatched IN_MOVED_FROM events read
                # before the gap in this batch, and stop holding the ones still
                # waiting in the delay queue for a partner: they are reported
                # as deletions, and a "to" half arriving later is reported as a
                # plain creation.
                sealed = _unmatched_moved_from(grouped)
                if sealed_moved_from is not None:
                    sealed_moved_from.extend(sealed)
                sealed_ids.update(id(event) for event in sealed)
                grouped = [event for event in grouped if not _is_unmatched_moved_from(event)]
                grouped.extend(sealed)
                while True:
                    pending_from = self._queue.remove(_is_unmatched_moved_from)
                    if pending_from is None:
                        break
                    assert isinstance(pending_from, InotifyEvent)
                    if sealed_moved_from is not None:
                        sealed_moved_from.append(pending_from)
                    sealed_ids.add(id(pending_from))
                    grouped.append(pending_from)
                grouped.append(inotify_event)
                continue

            def matching_from_event(event: InotifyEvent | InotifyMoveEvent) -> bool:
                return (
                    not isinstance(event, tuple)
                    and _is_unmatched_moved_from(event)
                    and id(event) not in sealed_ids
                    and event.cookie == inotify_event.cookie
                )

            if inotify_event.is_moved_to:
                # The low-level inotify wrapper knows what this move carried,
                # including when its two halves were read in different batches
                # or the directory was renamed again in the meantime.
                inotify = getattr(self, "_inotify", None)
                bookkeeping = inotify.take_move_record(inotify_event) if inotify is not None else None

                def pair(moved_from: InotifyEvent) -> InotifyMoveEvent:
                    return InotifyMoveEvent(moved_from, inotify_event, bookkeeping)

                # Check if move_from is already in the buffer
                for index, event in enumerate(grouped):
                    if matching_from_event(event):
                        assert isinstance(event, InotifyEvent)
                        grouped[index] = pair(event)
                        break
                else:
                    # Check if move_from is in delayqueue already
                    from_event = self._queue.remove(matching_from_event)
                    if from_event is not None:
                        assert isinstance(from_event, InotifyEvent)
                        grouped.append(pair(from_event))
                    else:
                        logger.debug("could not find matching move_from event")
                        grouped.append(inotify_event)
            else:
                grouped.append(inotify_event)
        return grouped

    def run(self) -> None:
        """Read event from `inotify` and add them to `queue`. When reading a
        IN_MOVE_TO event, remove the previous added matching IN_MOVE_FROM event
        and add them back to the queue as a paired :class:`InotifyMoveEvent`.
        """
        deleted_self = False
        while self.should_keep_running() and not deleted_self:
            inotify_events = self._inotify.read_events()
            sealed_moved_from: list[InotifyEvent] = []
            grouped_events = self._group_events(inotify_events, sealed_moved_from)
            # Sealed IN_MOVED_FROM events are released without delay once their
            # "to" counterpart arrived or can no longer be paired.
            sealed = {id(event) for event in sealed_moved_from}
            for inotify_event in grouped_events:
                if not isinstance(inotify_event, tuple) and inotify_event.is_ignored:
                    if inotify_event.src_path == self._inotify.path:
                        # Watch was removed explicitly (inotify_rm_watch(2)) or automatically (file
                        # was deleted, or filesystem was unmounted), stop watching for events
                        deleted_self = True
                    continue

                # Only add delay for unmatched move_from events
                delay = (
                    not isinstance(inotify_event, tuple)
                    and inotify_event.is_moved_from
                    and id(inotify_event) not in sealed
                )
                self._queue.put(inotify_event, delay=delay)

                if (
                    not isinstance(inotify_event, tuple)
                    and inotify_event.is_delete_self
                    and inotify_event.src_path == self._inotify.path
                ):
                    # Deleted the watched directory, stop watching for events
                    deleted_self = True
