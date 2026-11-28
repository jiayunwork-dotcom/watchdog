""":module: watchdog.observers.subscription
:synopsis: State shared by an observer and the application for one watch.

A :class:`~watchdog.observers.api.ObservedWatch` owns exactly one
:class:`Subscription`.  The object is created when the watch is scheduled and
lives as long as the application keeps a reference to the watch, which makes
it possible to query the outcome of a watch even after it has been
unscheduled.

When the bounded backlog mode of :class:`watchdog.observers.inotify.InotifyObserver`
is enabled, a subscription can become *invalidated*: its events can no longer
be trusted because event were dropped without being reported.  Applications
are expected to rescan the watched directory and schedule a new subscription
for it.  Unsubscribing moves the subscription to the *cancelled* state, which
is final.

"""

from __future__ import annotations

import enum
import threading


class SubscriptionState(enum.Enum):
    """Life cycle of a subscription.

    ``NORMAL``
        The subscription is producing events that can be trusted.
    ``INVALIDATED``
        Events were lost; the subscription will not produce any new event.
        The application has to rescan and schedule a new subscription.
    ``CANCELLED``
        The subscription was unscheduled (or the observer was stopped).
        Pending events of the subscription are discarded.
    """

    NORMAL = "normal"
    INVALIDATED = "invalidated"
    CANCELLED = "cancelled"


class SubscriptionInvalidationReason(enum.Enum):
    """Why a subscription was invalidated."""

    PENDING_EVENTS_LIMIT_EXCEEDED = "pending_events_limit_exceeded"
    """The next event could not be queued without exceeding the configured
    pending-event limit."""

    KERNEL_QUEUE_OVERFLOW = "kernel_queue_overflow"
    """The kernel reported that its inotify event queue overflowed."""


class Subscription:
    """Mutable state of a single scheduled watch.

    Instances are thread-safe.  The first invalidation reason wins, and a
    cancelled subscription can never become normal or invalidated again.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._state = SubscriptionState.NORMAL
        self._reason: SubscriptionInvalidationReason | None = None

    @property
    def state(self) -> SubscriptionState:
        """The current state of the subscription."""
        with self._lock:
            return self._state

    @property
    def reason(self) -> SubscriptionInvalidationReason | None:
        """Why the subscription was invalidated, or ``None``.

        This is the same reason that was reported in the
        :class:`watchdog.events.SubscriptionInvalidatedEvent` notification.
        """
        with self._lock:
            return self._reason

    @property
    def is_normal(self) -> bool:
        """``True`` while events of this subscription can be trusted."""
        return self.state is SubscriptionState.NORMAL

    @property
    def is_invalidated(self) -> bool:
        """``True`` if the subscription was invalidated."""
        return self.state is SubscriptionState.INVALIDATED

    @property
    def is_cancelled(self) -> bool:
        """``True`` if the subscription was cancelled."""
        return self.state is SubscriptionState.CANCELLED

    def invalidate(self, reason: SubscriptionInvalidationReason) -> bool:
        """Invalidate the subscription.

        :return: ``True`` if this call performed the transition, ``False`` if
            the subscription was already invalidated or cancelled.  Only the
            first reason is retained.
        """
        with self._lock:
            if self._state is not SubscriptionState.NORMAL:
                return False
            self._state = SubscriptionState.INVALIDATED
            self._reason = reason
            return True

    def cancel(self) -> bool:
        """Cancel the subscription.

        :return: ``True`` if this call performed the transition, ``False`` if
            the subscription was already cancelled.
        """
        with self._lock:
            if self._state is SubscriptionState.CANCELLED:
                return False
            self._state = SubscriptionState.CANCELLED
            return True
