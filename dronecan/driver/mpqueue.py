#
# Copyright (C) 2022 DroneCAN Development Team  <uavcan.org>
#
# This software is distributed under the terms of the MIT License.
#
'''
 multiprocessing queue for drivers that run their IO in a separate process (mavcan, mcast)
'''

import os
import sys
import time
import struct
import multiprocessing
import multiprocessing.queues
from multiprocessing.reduction import ForkingPickler

QUEUE_SHUTDOWN_TIMEOUT_SEC = 2.0


class ShutdownQueue(multiprocessing.queues.Queue):
    """
    multiprocessing.Queue that can release all its resources once the IO process is gone, even if
    the IO process died while the pipe was full.
    """

    _DRAIN_MARKER = 'dronecan.driver.mpqueue: queue drained'

    def __init__(self, maxsize=0):
        super(ShutdownQueue, self).__init__(maxsize, ctx=multiprocessing.get_context())
        self._reset_shutdown_state()

    def __setstate__(self, state):  # The IO process's copy is built without __init__
        super(ShutdownQueue, self).__setstate__(state)
        self._reset_shutdown_state()

    def _reset_shutdown_state(self):
        # Progress of shutdown(), tracked per step so an interrupted call can resume where it stopped
        self._drained = False
        self._sentinel_queued = False
        self._shutdown_done = False

    def shutdown(self, timeout=QUEUE_SHUTDOWN_TIMEOUT_SEC):
        """
        Discard unsent items, stop the feeder thread and close both pipe ends.
        Call only after the other process has exited. Returns False if the feeder thread could not be stopped.
        Can be called again after an interruption (e.g. Ctrl+C) or a False result; it continues where it stopped.
        """
        if self._shutdown_done:
            return True
        self.cancel_join_thread()
        thread = self._thread
        if thread is None or not thread.is_alive():
            # Nothing writes into the pipe (anymore)
            self.close()
            self._reader.close()
            self._writer.close()
            self._shutdown_done = True
            return True

        deadline = time.monotonic() + timeout
        if not self._drained:
            # The feeder may be blocked writing into a full pipe. Closing our read end can't be relied on to unblock
            # it: with fork, processes started later (e.g. the IO process of another port) inherit a copy.
            # Instead read the pipe ourselves and discard everything up to a marker queued behind all other items;
            # once a marker arrives, every write before it has completed. A retry queues another marker, since an
            # earlier one may have been read already (or partly); any marker left over is harmless.
            with self._notempty:
                self._buffer.clear()
                self._buffer.append(self._DRAIN_MARKER)
                self._notempty.notify()
            try:
                if not self._drain_to_marker(deadline):
                    return False
            except (OSError, EOFError):
                return False
            self._drained = True

        if not self._sentinel_queued:
            # Queue the close sentinel ourselves rather than through close(): close() sets _closed and drops its
            # finalizer before it appends the sentinel, so an interruption in between would lose the sentinel for
            # good. Queued behind any remaining marker; the feeder then closes both pipe ends and exits.
            # The flag is set only after the append, so a retry may queue a second sentinel, which is harmless:
            # the feeder exits at the first one. From here on the buffer must not be cleared.
            self._closed = True     # put() now raises
            with self._notempty:
                self._buffer.append(multiprocessing.queues._sentinel)
                self._notempty.notify()
            self._sentinel_queued = True
            self.close()            # Only drops the at-exit finalizer, which would queue yet another sentinel

        thread.join(max(deadline - time.monotonic(), 0.1))
        self._shutdown_done = not thread.is_alive()
        return self._shutdown_done

    def _drain_to_marker(self, deadline):
        """Read and discard pipe contents until a drain marker arrives. Returns False at the deadline."""
        marker_bytes = bytes(ForkingPickler.dumps(self._DRAIN_MARKER))
        if sys.platform == 'win32':
            # Message-mode pipe: every read returns whole messages (a message the IO process read partly before
            # dying comes back as one short message), so after poll() recv_bytes() returns at once.
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self._reader.poll(remaining):
                    return False
                if self._reader.recv_bytes() == marker_bytes:
                    return True

        # Byte-stream pipe: if the IO process died in the middle of reading a message, the stream no longer starts
        # at a length header, and recv_bytes() could take payload bytes as a huge length and block forever.
        # Read raw bytes instead, each read bounded by the deadline, and look for the marker as framed on the
        # pipe by Connection.send_bytes(): a 4-byte big-endian length, then the pickled marker.
        framed = struct.pack('!i', len(marker_bytes)) + marker_bytes
        fd = self._reader.fileno()
        window = b''
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self._reader.poll(remaining):
                return False
            chunk = os.read(fd, 65536)      # Readable, so this returns what is there without blocking
            if not chunk:
                return False                # No writer left
            window += chunk
            if framed in window:
                return True
            window = window[-(len(framed) - 1):]    # Keep enough to match a marker split across reads
