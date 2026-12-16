#
# Copyright (C) 2022 DroneCAN Development Team  <uavcan.org>
#
# This software is distributed under the terms of the MIT License.
#
'''
 driver for CAN over MAVLink, using MAV_CMD_CAN_FORWARD and CAN_FRAME messages

 Parent process death detection is most reliable on Python 3.8+ because
 multiprocessing.parent_process() is used when available. On Windows with
 Python 3.7, this API is unavailable and os.getppid() is not used as fallback,
 so parent death detection is effectively disabled.
'''

import os
import sys
import time
import contextlib
import select
import signal
import struct
import threading
import multiprocessing
import multiprocessing.queues
from multiprocessing.reduction import ForkingPickler
from logging import getLogger
from .common import DriverError, CANFrame, AbstractDriver
from pymavlink import mavutil

try:
    import queue
except ImportError:
    # noinspection PyPep8Naming,PyUnresolvedReferences
    import Queue as queue

if 'darwin' in sys.platform:
    RX_QUEUE_SIZE = 32767   # http://stackoverflow.com/questions/5900985/multiprocessing-queue-maxsize-limit-is-32767
else:
    RX_QUEUE_SIZE = 1000000
TX_QUEUE_SIZE = 1000
TX_PRIORITY_QUEUE_SIZE = 500
CAN_TYPES = ['CAN_FRAME', 'CANFD_FRAME']

logger = getLogger(__name__)
kill_process = False


MAVCAN_RECV_TIMEOUT_IDLE_SEC = 0.001
MAVCAN_RECV_TIMEOUT_BUSY_SEC = 0.000
MAVCAN_DEFAULT_BAUDRATE = 921600
MAVCAN_HIGH_PRIORITY_MAX = 10
MAVCAN_QUEUE_SHUTDOWN_TIMEOUT_SEC = 2.0


class _MAVCANQueue(multiprocessing.queues.Queue):
    """
    multiprocessing.Queue that can release all its resources once the IO process is gone, even if
    the IO process died while the pipe was full.
    """

    _DRAIN_MARKER = 'dronecan.driver.mavcan: queue drained'

    def __init__(self, maxsize=0):
        super(_MAVCANQueue, self).__init__(maxsize, ctx=multiprocessing.get_context())
        self._reset_shutdown_state()

    def __setstate__(self, state):  # The IO process's copy is built without __init__
        super(_MAVCANQueue, self).__setstate__(state)
        self._reset_shutdown_state()

    def _reset_shutdown_state(self):
        # Progress of shutdown(), tracked per step so an interrupted call can resume where it stopped
        self._drained = False
        self._sentinel_queued = False
        self._shutdown_done = False

    def shutdown(self, timeout=MAVCAN_QUEUE_SHUTDOWN_TIMEOUT_SEC):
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
            # it: with fork, processes started later (e.g. the IO process of another MAVCAN port) inherit a copy.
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


def parent_process_alive(parent_pid):
    '''check if the process that spawned us is still alive.

    We can't compare os.getppid() to parent_pid: under the 'forkserver'
    start method (the default on Linux from Python 3.14) the IO process is
    forked from the fork-server, so getppid() returns the fork-server's pid,
    not the bridge's. Check the recorded parent pid directly instead.'''
    if sys.platform.startswith('win'):
        return True             # os.kill(pid, 0) is unreliable on Windows
    try:
        os.kill(parent_pid, 0)
    except OSError:
        return False
    return True


class ControlMessage(object):
    def __init__(self, command, data):
        self.command = command
        self.data = data


def tx_wait_fd(tx_queue):
    '''fd that becomes readable when a frame is queued for transmit.

    Returns None where it cannot be used, in which case the IO loop
    falls back to waiting on the link alone. select() on Windows only
    accepts sockets, so the link and the queue cannot be waited on
    together there.'''
    if sys.platform.startswith('win'):
        return None
    try:
        return tx_queue._reader.fileno()
    except Exception:
        return None

def io_process(url, bus, target_system, baudrate, tx_queue, tx_priority_queue, rx_queue, exit_queue, parent_pid):
    if os.name == 'posix':
        # This process is stopped with terminate() (SIGTERM): by close(), and at interpreter exit by multiprocessing's
        # own exit handler, which then joins it without a timeout, before MAVCAN.__del__ can run. The child inherits
        # the parent's SIGTERM disposition and signal mask (and with fork its Python handlers); if the application
        # ignores, blocks or handles SIGTERM without exiting, this process would survive and the exit would hang.
        # Restore the default action (terminate) first thing, to keep the window in which SIGTERM is lost tiny.
        try:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            if hasattr(signal, 'pthread_sigmask'):
                signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGTERM])
        except (ValueError, OSError):
            logger.debug('Could not reset SIGTERM handling in MAVCAN IO process', exc_info=True)

    # leave Ctrl-C (SIGINT) handling to the parent process; this daemon
    # child is torn down when the parent exits
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    os.environ['MAVLINK20'] = '1'

    # By default a process that has put items on a multiprocessing queue does not exit until its
    # feeder thread has written them all into the pipe. Once the parent stops reading (it is
    # closing), a busy bus fills the pipe and this process could never exit, hanging the parent's
    # join() in MAVCAN.close(). Received frames nobody will read can be dropped instead.
    rx_queue.cancel_join_thread()

    if os.name == 'nt':
        try:
            import ctypes
            ABOVE_NORMAL_PRIORITY_CLASS = 0x00008000
            ctypes.windll.kernel32.SetPriorityClass(ctypes.windll.kernel32.GetCurrentProcess(),
                                                    ABOVE_NORMAL_PRIORITY_CLASS)
        except Exception:
            logger.debug('Could not raise MAVCAN IO process priority on Windows', exc_info=True)

    # If the parent process dies unexpectedly, stop this IO process to avoid leaving a stale
    # MAVLink connection running that can interfere with new instances.
    parent_sentinel = None
    mp_wait = None
    has_parent_process_api = hasattr(multiprocessing, 'parent_process')
    try:
        parent = multiprocessing.parent_process() if has_parent_process_api else None
        if parent is not None:
            parent_sentinel = parent.sentinel
            from multiprocessing.connection import wait as mp_wait  # type: ignore
    except Exception:
        parent_sentinel = None
        mp_wait = None
    target_component = 0
    last_enable = time.time()
    conn = None
    filter_list = None
    signing_key = None
    firmware_update_mode = False
    last_loss_print_t = time.time()
    exit_proc = False
    readonly = False

    def connect():
        nonlocal conn, readonly
        conn = mavutil.mavlink_connection(url, baud=baudrate, source_system=250,
                                          source_component=mavutil.mavlink.MAV_COMP_ID_MAVCAN,
                                          dialect='ardupilotmega')
        if conn is None:
            raise DriverError('unable to connect to %s' % url)
        if signing_key is not None:
            conn.setup_signing(signing_key, sign_outgoing=True)

        readonly = isinstance(conn, mavutil.mavlogfile)

    def reconnect():
        nonlocal exit_proc
        while True and not exit_proc:
            if (not exit_queue.empty() and exit_queue.get() == "QUIT"):
                exit_proc = True
                return
            try:
                time.sleep(1)
                logger.info('reconnecting to %s' % url)
                connect()
                return
            except Exception:
                continue

    def enable_can_forward():
        '''re-enable CAN forwarding. Called at 1Hz'''
        if readonly:
            return
        nonlocal last_enable
        last_enable = time.time()
        conn.mav.command_long_send(
            target_system,
            target_component,
            mavutil.mavlink.MAV_CMD_CAN_FORWARD,
            0,
            bus+1,
            0,
            0,
            0,
            0,
            0,
            0)
        if filter_list is not None:
            ids = sorted(filter_list[:16])
            num_ids = len(ids)
            if len(ids) < 16:
                ids += [0]*(16-num_ids)
            try:
                conn.mav.can_filter_modify_send(
                    target_system,
                    target_component,
                    bus+1,
                    mavutil.mavlink.CAN_FILTER_REPLACE,
                    num_ids,
                    ids)
            except Exception as ex:
                print(ex)

    def handle_control_message(m):
        '''handle a ControlMessage'''
        if m.command == "BusNum":
            nonlocal bus
            bus = int(m.data)
        elif m.command == "FilterList":
            nonlocal filter_list
            filter_list = m.data
        elif m.command == "SigningKey":
            nonlocal signing_key
            signing_key = m.data
            conn.setup_signing(signing_key, sign_outgoing=True)
        elif m.command == 'FirmwareUpdateMode':
            nonlocal firmware_update_mode
            firmware_update_mode = bool(m.data)

    connect()
    enable_can_forward()

    if os.name == 'nt' and not has_parent_process_api:
        logger.warning('Python 3.8+ is recommended on Windows for parent process death detection in MAVCAN IO process')

    # Both transmit queues are waited on together with the link (not on Windows, see tx_wait_fd)
    tx_fd = tx_wait_fd(tx_queue)
    tx_priority_fd = tx_wait_fd(tx_priority_queue)

    def wait_set():
        '''fds to wait on, or None to fall back to a blocking receive.
        Recomputed each pass because reconnect() replaces conn.'''
        if tx_fd is None or tx_priority_fd is None or conn.fd is None:
            return None
        return [conn.fd, tx_fd, tx_priority_fd]

    while True:
        drained_count = 0
        pending_control_message = None
        try:
            if mp_wait is not None and parent_sentinel is not None and mp_wait([parent_sentinel], timeout=0):
                # Parent process is gone.
                conn.close()
                return
        except Exception:
            pass
        if (not exit_queue.empty() and exit_queue.get() == "QUIT") or exit_proc:
            conn.close()
            return
        # Fallback when the parent sentinel is unavailable. On Windows with Python < 3.8 this is
        # effectively disabled, since parent_process_alive() cannot check a pid there.
        if parent_sentinel is None and not parent_process_alive(parent_pid):
            # ensure we die when parent dies
            conn.close()
            return
        while True:
            if (not exit_queue.empty() and exit_queue.get() == "QUIT") or exit_proc:
                conn.close()
                return
            try:
                frame = tx_priority_queue.get_nowait()
            except queue.Empty:
                break
            drained_count += 1
            if readonly:
                continue
            if isinstance(frame, ControlMessage):
                # Controls are queued separately for responsiveness, but must
                # not overtake data already waiting in the normal FIFO queue.
                pending_control_message = frame
                break
            message_id = frame.id
            if frame.extended:
                message_id |= 1<<31
            message = frame.data
            mlen = len(message)
            if mlen < frame.MAX_DATA_LENGTH:
                message += bytearray([0]*(frame.MAX_DATA_LENGTH-mlen))
            try:
                send_started_at = time.monotonic()
                if frame.canfd:
                    conn.mav.canfd_frame_send(
                        target_system,
                        target_component,
                        bus,
                        mlen,
                        message_id,
                        message)
                else:
                    conn.mav.can_frame_send(
                        target_system,
                        target_component,
                        bus,
                        mlen,
                        message_id,
                        message)
            except Exception as ex:
                print(ex)
            if time.time() - last_enable > 1:
                enable_can_forward()

        while True:
            if (not exit_queue.empty() and exit_queue.get() == "QUIT") or exit_proc:
                conn.close()
                return
            try:
                frame = tx_queue.get_nowait()
            except queue.Empty:
                break
            drained_count += 1
            if readonly:
                continue
            if isinstance(frame, ControlMessage):
                handle_control_message(frame)
                continue
            message_id = frame.id
            if frame.extended:
                message_id |= 1<<31
            message = frame.data
            mlen = len(message)
            if mlen < frame.MAX_DATA_LENGTH:
                message += bytearray([0]*(frame.MAX_DATA_LENGTH-mlen))
            try:
                send_started_at = time.monotonic()
                if frame.canfd:
                    conn.mav.canfd_frame_send(
                        target_system,
                        target_component,
                        bus,
                        mlen,
                        message_id,
                        message)
                else:
                    conn.mav.can_frame_send(
                        target_system,
                        target_component,
                        bus,
                        mlen,
                        message_id,
                        message)
            except Exception as ex:
                print(ex)
            if time.time() - last_enable > 1:
                enable_can_forward()

        if pending_control_message is not None:
            handle_control_message(pending_control_message)

        recv_timeout_sec = MAVCAN_RECV_TIMEOUT_BUSY_SEC if drained_count > 0 else MAVCAN_RECV_TIMEOUT_IDLE_SEC
        if recv_timeout_sec > 0.0 and (not tx_priority_queue.empty() or not tx_queue.empty()):
            recv_timeout_sec = MAVCAN_RECV_TIMEOUT_BUSY_SEC
        wait_fds = wait_set()
        try:
            if wait_fds is None:
                m = conn.recv_match(type=CAN_TYPES, blocking=True, timeout=recv_timeout_sec)
            else:
                # Wait on the link and the transmit queues together. A
                # blocking receive here would hold a frame queued just
                # after the drain above until the receive times out,
                # putting milliseconds of latency on every frame we
                # send. Take anything already parsed first, since the
                # link fd is not readable while a decoded message sits
                # in the connection's own buffer.
                m = conn.recv_match(type=CAN_TYPES, blocking=False)
                if m is None and recv_timeout_sec > 0.0:
                    select.select(wait_fds, [], [], recv_timeout_sec)
                    m = conn.recv_match(type=CAN_TYPES, blocking=False)
        except Exception as ex:
            reconnect()
            continue
        now = time.time()
        if m is None:
            if now - last_enable > 1:
                enable_can_forward()
            if now - last_loss_print_t > 5:
                last_loss_print_t = now
                print("MAVLink packet loss %.2f%%" % conn.packet_loss())
            continue
        if target_system == 0:
            target_system = m.get_srcSystem()
        is_extended = (m.id & (1<<31)) != 0
        is_canfd = m.get_type() == 'CANFD_FRAME'
        canid = m.id & 0x1FFFFFFF
        frame = CANFrame(canid, m.data[:m.len], is_extended, canfd=is_canfd)
        rx_queue.put_nowait(frame)


# MAVLink CAN driver
#
class MAVCAN(AbstractDriver):
    """
    Driver for MAVLink CAN bus adapters, using CAN_FRAME MAVLink packets
    """

    def __init__(self, url, **kwargs):
        super(MAVCAN, self).__init__()
        self.bus = kwargs.get('bus_number', 1) - 1
        self.target_system = kwargs.get('mavlink_target_system', 0)
        self.filter_list = None
        baudrate = kwargs.get('baudrate', MAVCAN_DEFAULT_BAUDRATE)

        self._lifecycle_lock = threading.RLock()    # Serializes close()
        # Guards _queues_closed against queue use in other threads. Reentrant, so close() from a signal handler can
        # check whether it interrupted a queue operation on its own thread (see close()) instead of deadlocking.
        self._queue_lock = threading.RLock()
        self._queue_ops_active = 0              # Queue operations holding _queue_lock (all on one thread)
        self._close_deferred = False            # close() was called during a queue operation; it runs when that ends
        self._queues_closed = False             # Set once close() starts shutting the queues down
        self._queues_shutdown_complete = False
        self.rx_queue = _MAVCANQueue(maxsize=RX_QUEUE_SIZE)
        self.tx_queue = _MAVCANQueue(maxsize=TX_QUEUE_SIZE)
        self.tx_priority_queue = _MAVCANQueue(maxsize=TX_PRIORITY_QUEUE_SIZE)
        self.exit_queue = _MAVCANQueue(maxsize=1)
        # At interpreter exit multiprocessing joins the feeder thread of every queue we have written to, after it
        # has stopped the (daemon) IO process. With a full pipe that join never returns, so the app could hang on
        # exit if close() wasn't called. Unsent frames are worthless then; let the exit discard them.
        for q in (self.tx_queue, self.tx_priority_queue, self.exit_queue):
            q.cancel_join_thread()
        self.firmware_update_mode = False

        self.proc = multiprocessing.Process(target=io_process, name='mavcan_io_process',
                                            args=(url, self.bus, self.target_system, baudrate,
                            self.tx_queue, self.tx_priority_queue,
                            self.rx_queue, self.exit_queue, os.getpid()))
        self.proc.daemon = True
        self.proc.start()

        # allow signing pass phrase in environment
        pass_phrase = os.environ.get("DRONECAN_SIGNING_KEY",None)
        if pass_phrase:
            self.set_signing_passphrase(pass_phrase)

    CLOSE_TIMEOUT_SEC = 2.0

    def close(self):
        # Called from a signal handler that interrupted receive() or _put() on this thread: that operation holds
        # _queue_lock and can't release it until the handler returns, so waiting for it here would deadlock, as
        # would waiting for _lifecycle_lock held by a close() in another thread that waits for _queue_lock.
        # Instead stop further queue use now and leave the close to the operation, which runs it as it unwinds;
        # it never blocks, so that happens as soon as the handler returns (or raises, e.g. SystemExit).
        # A non-blocking acquire of the reentrant lock succeeds here if it is free or already held by this thread;
        # an operation in progress then can only be one this thread interrupted.
        if self._queue_lock.acquire(False):
            try:
                if self._queue_ops_active:
                    self._queues_closed = True
                    self._close_deferred = True
                    return
            finally:
                self._queue_lock.release()
        # One close() at a time: concurrent callers would race on QUIT and on killing the IO process, and would
        # steal each other's reads while draining the queue pipes. A caller that waited finds the work done.
        # Reentrant, in case close() is reached again from the same thread.
        with self._lifecycle_lock:
            self._close_deferred = False
            self._close_locked()

    def _close_locked(self):
        # Each step records its progress, so a close() interrupted by e.g. Ctrl+C can be retried and finishes the job.
        proc = self.proc
        if proc is not None:
            # Ask a running IO process to quit. Not during interpreter shutdown (close() called from __del__):
            # the first put starts the queue's feeder thread, and starting a thread then blocks forever.
            if proc.is_alive() and not sys.is_finalizing():
                try:
                    self.exit_queue.put_nowait("QUIT")
                except queue.Full:
                    pass
            proc.join(self.CLOSE_TIMEOUT_SEC)
            if proc.is_alive():
                logger.warning('MAVCAN IO process did not exit within %.1f s; terminating it', self.CLOSE_TIMEOUT_SEC)
                proc.terminate()
                proc.join(self.CLOSE_TIMEOUT_SEC)
            if proc.is_alive():
                # SIGTERM can be ignored or handled without exiting; an unjoined child would hang interpreter shutdown.
                logger.warning('MAVCAN IO process survived terminate(); killing it')
                proc.kill()
                proc.join(self.CLOSE_TIMEOUT_SEC)
            if proc.is_alive():
                return      # Keep the queues open; a later close() tries again
            self.proc = None

        # The IO process is gone: discard unsent frames and release the feeder threads and pipe handles,
        # so repeated open/close cycles don't leak them. Queues already shut down return at once.
        if self._queues_shutdown_complete:
            return
        with self._queue_lock:
            # Waits for a send or receive in progress; later ones see the flag and leave the queues alone
            self._queues_closed = True
        if sys.is_finalizing():
            # close() from __del__ at interpreter exit: feeder threads may no longer run, so draining would only wait
            # out its timeout. Their joins are cancelled already, and the OS releases the pipes when the process exits.
            return
        stopped = [q.shutdown() for q in (self.tx_queue, self.tx_priority_queue, self.exit_queue, self.rx_queue)]
        self._queues_shutdown_complete = all(stopped)
        if not self._queues_shutdown_complete:
            logger.warning('MAVCAN: could not stop all queue feeder threads; their pipes stay open')

    def __del__(self):
        self.close()

    @staticmethod
    def _extract_uavcan_priority(frame):
        if not getattr(frame, 'extended', False):
            return None
        return (frame.id >> 24) & 0x1F

    @contextlib.contextmanager
    def _queue_access(self):
        """
        Hold _queue_lock for one non-blocking queue operation, so close() can't shut the queues down in the middle
        of it. Yields False once the queues are closed; then they must not be used.
        """
        try:
            with self._queue_lock:
                self._queue_ops_active += 1
                try:
                    yield not self._queues_closed
                finally:
                    self._queue_ops_active -= 1
        finally:
            if self._close_deferred:
                self.close()    # Requested while the operation ran (from a signal handler); defers again if nested

    def _put(self, q, item):
        with self._queue_access() as is_open:
            if is_open:     # Closed: nothing would send it
                q.put_nowait(item)

    def _put_control_message(self, message):
        # Control messages should be applied ASAP to keep runtime mode transitions responsive.
        self._put(self.tx_priority_queue, message)

    def _is_high_priority_frame(self, frame):
        if not self.firmware_update_mode:
            return False
        priority = self._extract_uavcan_priority(frame)
        return priority is not None and priority <= MAVCAN_HIGH_PRIORITY_MAX

    def receive(self, timeout=None):
        tstart = time.time()
        while True:
            frame = None
            with self._queue_access() as is_open:
                if is_open:
                    try:
                        frame = self.rx_queue.get(block=0)
                    except queue.Empty:
                        pass
            closed = not is_open
            if frame is not None:
                self._rx_hook(frame)
                return frame
            if closed:
                # No frames will arrive. Wait out the timeout so polling callers don't busy-loop.
                if timeout:
                    time.sleep(max(tstart + timeout - time.time(), 0))
                return None
            if timeout is not None:
                timeout = max(timeout, 0.001)
                if time.time() >= tstart + timeout:
                    return

    def send_frame(self, frame):
        if self._queues_closed:
            return      # Closed: nothing would send it
        self._tx_hook(frame)        # May itself call close(); _put() checks again
        if self._is_high_priority_frame(frame):
            self._put(self.tx_priority_queue, frame)
        else:
            self._put(self.tx_queue, frame)

    def detect_mavlink_baud(device_name, baudrate):
        '''return the baudrate of a MAVLink device, or None if none is detected'''
        os.environ['MAVLINK20'] = '1'
        baud_candidates = [baudrate, MAVCAN_DEFAULT_BAUDRATE, 115200]
        seen = set()
        ordered_bauds = []
        for b in baud_candidates:
            if b in seen:
                continue
            seen.add(b)
            ordered_bauds.append(b)

        for baud in ordered_bauds:
            conn = None
            try:
                conn = mavutil.mavlink_connection(device_name,
                                                  baud=baud,
                                                  source_system=250,
                                                  source_component=mavutil.mavlink.MAV_COMP_ID_MAVCAN)
                if not conn:
                    continue
                m = conn.recv_match(blocking=True, type=['HEARTBEAT', 'ATTITUDE', 'SYS_STATUS'], timeout=1.1)
                if m is not None:
                    return baud
            except Exception:
                continue
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        return None

    def is_mavlink_port(device_name, baudrate):
        '''check if a device is sending mavlink'''
        return MAVCAN.detect_mavlink_baud(device_name, baudrate) is not None

    def set_filter_list(self, ids):
        '''set list of message IDs to accept, sent to the remote capture node with mavcan'''
        self.filter_list = ids
        self._put_control_message(ControlMessage('FilterList', self.filter_list))

    def get_filter_list(self, ids):
        '''set list of message IDs to accept, sent to the remote capture node with mavcan'''
        return self.filter_list

    def set_bus(self, busnum):
        '''set the remote bus number to attach to'''
        if busnum <= 0:
            raise DriverError('invalid bus %s' % busnum)
        self.bus = busnum - 1
        self._put_control_message(ControlMessage('BusNum', self.bus))

    def get_bus(self):
        '''get the remote bus number we are attached to'''
        return self.bus+1

    def get_filter_list(self):
        '''get the current filter list'''
        return self.filter_list

    def passphrase_to_key(self, passphrase):
        '''convert a passphrase to a 32 byte key'''
        import hashlib
        h = hashlib.new('sha256')
        if sys.version_info[0] >= 3:
            passphrase = passphrase.encode('ascii')
        h.update(passphrase)
        return h.digest()

    def set_signing_passphrase(self, passphrase):
        '''set MAVLink2 signing passphrase'''
        signing_key = self.passphrase_to_key(passphrase)
        self._put_control_message(ControlMessage('SigningKey', signing_key))

    def set_firmware_update_mode(self, enabled):
        self.firmware_update_mode = bool(enabled)
        self._put_control_message(ControlMessage('FirmwareUpdateMode', self.firmware_update_mode))
