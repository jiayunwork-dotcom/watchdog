from __future__ import annotations

import pytest

from watchdog.utils import platform

if not platform.is_linux():
    pytest.skip("GNU/Linux only.", allow_module_level=True)

import os
import random
import time

from watchdog.observers.inotify_buffer import InotifyBuffer

from .shell import mkdir, mount_tmpfs, mv, rm, touch, unmount


def wait_for_move_event(read_event):
    while True:
        event = read_event()
        if isinstance(event, tuple) or event.is_move:
            return event


@pytest.mark.timeout(5)
def test_move_from(p):
    mkdir(p("dir1"))
    mkdir(p("dir2"))
    touch(p("dir1", "a"))

    inotify = InotifyBuffer(p("dir1").encode())
    mv(p("dir1", "a"), p("dir2", "b"))
    event = wait_for_move_event(inotify.read_event)
    assert event.is_moved_from
    assert event.src_path == p("dir1", "a").encode()
    inotify.close()


@pytest.mark.timeout(5)
def test_move_to(p):
    mkdir(p("dir1"))
    mkdir(p("dir2"))
    touch(p("dir1", "a"))

    inotify = InotifyBuffer(p("dir2").encode())
    mv(p("dir1", "a"), p("dir2", "b"))
    event = wait_for_move_event(inotify.read_event)
    assert event.is_moved_to
    assert event.src_path == p("dir2", "b").encode()
    inotify.close()


@pytest.mark.timeout(5)
def test_move_internal(p):
    mkdir(p("dir1"))
    mkdir(p("dir2"))
    touch(p("dir1", "a"))

    inotify = InotifyBuffer(p("").encode(), recursive=True)
    mv(p("dir1", "a"), p("dir2", "b"))
    frm, to = wait_for_move_event(inotify.read_event)
    assert frm.src_path == p("dir1", "a").encode()
    assert to.src_path == p("dir2", "b").encode()
    inotify.close()


@pytest.mark.timeout(10)
def test_move_internal_batch(p):
    n = 100
    mkdir(p("dir1"))
    mkdir(p("dir2"))
    files = [str(i) for i in range(n)]
    for f in files:
        touch(p("dir1", f))

    inotify = InotifyBuffer(p("").encode(), recursive=True)

    random.shuffle(files)
    for f in files:
        mv(p("dir1", f), p("dir2", f))

    # Check that all n events are paired
    for _ in range(n):
        frm, to = wait_for_move_event(inotify.read_event)
        assert os.path.dirname(frm.src_path).endswith(b"/dir1")
        assert os.path.dirname(to.src_path).endswith(b"/dir2")
        assert frm.name == to.name
    inotify.close()


def _read_paired_events(inotify, count):
    paired = []
    while len(paired) < count:
        event = inotify.read_event()
        if isinstance(event, tuple):
            paired.append(event)
    return paired


@pytest.mark.timeout(10)
def test_consecutive_directory_renames_keep_each_move_bookkeeping(p):
    # A -> B -> C, with both renames done before the buffer catches up. The
    # bookkeeping attached to each paired move must describe that move's own
    # source and destination instead of both looking like they started at B.
    mkdir(p("A", "sub"), parents=True)
    mkdir(p("A", "sub", "deep"))
    touch(p("A", "f1"))
    touch(p("A", "sub", "f2"))
    touch(p("A", "sub", "deep", "f3"))

    inotify = InotifyBuffer(p("").encode(), recursive=True)

    mv(p("A"), p("B"))
    mv(p("B"), p("C"))

    first_move, second_move = _read_paired_events(inotify, 2)
    inotify.close()

    assert first_move.moved_from.src_path == p("A").encode()
    assert first_move.moved_to.src_path == p("B").encode()
    assert second_move.moved_from.src_path == p("B").encode()
    assert second_move.moved_to.src_path == p("C").encode()

    first_descendants = dict(first_move.bookkeeping.descendants)
    assert first_descendants == {
        p("A", "sub").encode(): True,
        p("A", "sub", "deep").encode(): True,
        p("A", "f1").encode(): False,
        p("A", "sub", "f2").encode(): False,
        p("A", "sub", "deep", "f3").encode(): False,
    }

    second_descendants = dict(second_move.bookkeeping.descendants)
    assert second_descendants == {
        p("B", "sub").encode(): True,
        p("B", "sub", "deep").encode(): True,
        p("B", "f1").encode(): False,
        p("B", "sub", "f2").encode(): False,
        p("B", "sub", "deep", "f3").encode(): False,
    }


@pytest.mark.timeout(10)
def test_consecutive_renames_account_for_intermediate_changes(p):
    # Entries created between the two renames only follow the second one, and
    # entries deleted in between are absent from the second move report.
    mkdir(p("A", "sub"), parents=True)
    touch(p("A", "f1"))
    touch(p("A", "sub", "f2"))

    inotify = InotifyBuffer(p("").encode(), recursive=True)

    mv(p("A"), p("B"))
    touch(p("B", "new_file"))
    mkdir(p("B", "new_dir"))
    rm(p("B", "f1"))
    mv(p("B"), p("C"))

    first_move, second_move = _read_paired_events(inotify, 2)
    inotify.close()

    first_paths = {path for path, _ in first_move.bookkeeping.descendants}
    assert p("A", "f1").encode() in first_paths
    assert p("A", "sub", "f2").encode() in first_paths

    second_paths = {path for path, _ in second_move.bookkeeping.descendants}
    assert second_paths == {
        p("B", "sub").encode(),
        p("B", "sub", "f2").encode(),
        p("B", "new_file").encode(),
        p("B", "new_dir").encode(),
    }


@pytest.mark.timeout(5)
def test_delete_watched_directory(p):
    mkdir(p("dir"))
    inotify = InotifyBuffer(p("dir").encode())
    rm(p("dir"), recursive=True)

    # Wait for the event to be picked up
    inotify.read_event()

    # Ensure InotifyBuffer shuts down cleanly without raising an exception
    inotify.close()


@pytest.mark.timeout(5)
@pytest.mark.skipif("GITHUB_REF" not in os.environ, reason="sudo password prompt")
def test_unmount_watched_directory_filesystem(p):
    mkdir(p("dir1"))
    mount_tmpfs(p("dir1"))
    mkdir(p("dir1/dir2"))
    inotify = InotifyBuffer(p("dir1/dir2").encode())
    unmount(p("dir1"))

    # Wait for the event to be picked up
    inotify.read_event()

    # Ensure InotifyBuffer shuts down cleanly without raising an exception
    inotify.close()
    assert not inotify.is_alive()


def delay_call(function, seconds):
    def delayed(*args, **kwargs):
        time.sleep(seconds)

        return function(*args, **kwargs)

    return delayed


class InotifyBufferDelayedRead(InotifyBuffer):
    def run(self, *args, **kwargs):
        # Introduce a delay to trigger the race condition where the file descriptor is
        # closed prior to a read being triggered.
        self._inotify.read_events = delay_call(self._inotify.read_events, 1)

        return super().run(*args, **kwargs)


@pytest.mark.parametrize(argnames="cls", argvalues=[InotifyBuffer, InotifyBufferDelayedRead])
def test_close_should_terminate_thread(p, cls):
    inotify = cls(p("").encode(), recursive=True)

    assert inotify.is_alive()
    inotify.close()
    assert not inotify.is_alive()
