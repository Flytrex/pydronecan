#
# Copyright (C) 2023 DroneCAN Development Team  <dronecan.org>
#
# This software is distributed under the terms of the MIT License.
#
'''
 driver for CAN over UDP multicast

 multicast address is 239.65.82.B, last octet is logical bus number
 UDP port number is 57732

 packet format is

   - MAGIC 0x2934 16 bit
   - 16 bit CRC CRC-16-CCITT (over all bytes after CRC)
   - 16 bit flags
   - 32 bit message ID
   - data[]

 all data is little endian

 standard URLs
   mcast:  -> first bus
   mcast:0  -> first bus
   mcast:1  -> 2nd bus
'''

MCAST_ADDRESS_BASE = "239.65.82"
MCAST_PORT = 57732
MCAST_MAGIC = 0x2934
MCAST_FLAG_CANFD = 0x0001
MCAST_MAX_PKT_LEN = 74 # 64 byte data + 10 byte header

import os
import sys
import time
import contextlib
import signal
import threading
import multiprocessing
import socket
import struct
import errno
import select
import dronecan.dsdl.common as common
from logging import getLogger
from .common import DriverError, CANFrame, AbstractDriver
from .mpqueue import ShutdownQueue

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

logger = getLogger(__name__)

RUNNING_ON_WINDOWS = False
try:
    # noinspection PyUnresolvedReferences
    sys.getwindowsversion()
    RUNNING_ON_WINDOWS = True
except Exception:
    pass

def parent_process_alive(parent_pid):
    '''check if the process that spawned us is still alive.

    We can't compare os.getppid() to parent_pid: under the 'forkserver'
    start method (the default on Linux from Python 3.14) the IO process is
    forked from the fork-server, so getppid() returns the fork-server's pid,
    not the parent's. Check the recorded parent pid directly instead.'''
    if RUNNING_ON_WINDOWS:
        return True             # os.kill(pid, 0) is unreliable on Windows
    try:
        os.kill(parent_pid, 0)
    except OSError:
        return False
    return True


def io_process(url, tx_queue, rx_queue, exit_queue, parent_pid):
    if os.name == 'posix':
        # This process is stopped with terminate() (SIGTERM): by close(), and at interpreter exit by multiprocessing's
        # own exit handler, which then joins it without a timeout, before mcast.__del__ can run. The child inherits
        # the parent's SIGTERM disposition and signal mask (and with fork its Python handlers); if the application
        # ignores, blocks or handles SIGTERM without exiting, this process would survive and the exit would hang.
        # Restore the default action (terminate) first thing, to keep the window in which SIGTERM is lost tiny.
        try:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            if hasattr(signal, 'pthread_sigmask'):
                signal.pthread_sigmask(signal.SIG_UNBLOCK, [signal.SIGTERM])
        except (ValueError, OSError):
            logger.debug('Could not reset SIGTERM handling in mcast IO process', exc_info=True)

    # leave Ctrl-C (SIGINT) handling to the parent process; this daemon
    # child is torn down when the parent exits
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    # By default a process that has put items on a multiprocessing queue does not exit until its
    # feeder thread has written them all into the pipe. Once the parent stops reading (it is
    # closing), a busy bus fills the pipe and this process could never exit, hanging the parent's
    # join() in mcast.close(). Received frames nobody will read can be dropped instead.
    rx_queue.cancel_join_thread()

    def should_exit():
        '''return True when the parent has asked us to quit or has died'''
        if not exit_queue.empty() and exit_queue.get() == "QUIT":
            return True
        return not parent_process_alive(parent_pid)

    port = None
    port_out = None
    myport = None
    need_connect = True

    def connect():
        nonlocal port, port_out

        a = url.split(':')
        # acceptable URL forms
        # mcast:  -> DEFAULT_MCAST_ADDRESS
        mcast_port = MCAST_PORT
        mcast_bus = 0
        if len(a) == 1 and len(a[0]) > 0:
            mcast_bus = int(a[0])
        mcast_ip = MCAST_ADDRESS_BASE + ".%u" % mcast_bus

        port = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        if port is None:
            raise DriverError('unable to connect to %s' % url)
        port.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if RUNNING_ON_WINDOWS:
            port.bind(('0.0.0.0', mcast_port))
        else:
            port.bind((mcast_ip, mcast_port))
        mreq = struct.pack("4sl", socket.inet_aton(mcast_ip), socket.INADDR_ANY)
        port.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        port.setblocking(0)

        port_out = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if port_out is None:
            raise DriverError('unable to connect to %s' % url)
        port_out.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        port_out.setblocking(0)
        port_out.connect((mcast_ip, mcast_port))


    while True:
        if should_exit():
            if port is not None:
                port.close()
            if port_out is not None:
                port_out.close()
            return
        if need_connect:
            time.sleep(0.1)
            need_connect = False
            connect()
            continue

        while not tx_queue.empty():
            frame = tx_queue.get()
            message_id = frame.id
            if frame.extended:
                message_id |= 1<<31
            flags = MCAST_FLAG_CANFD if frame.canfd else 0
            body = struct.pack("<HI", flags, message_id) + frame.data
            hdr = struct.pack("<HH", MCAST_MAGIC, common.crc16_from_bytes(body))
            pkt = hdr + body

            try:
                port_out.send(pkt)
            except Exception as ex:
                need_connect = True
                continue

        try:
            select.select([port.fileno()], [], [], 0.01)
        except Exception as ex:
            need_connect = True
            pass

        try:
            data, new_addr = port.recvfrom(MCAST_MAX_PKT_LEN)
            if myport is None:
                try:
                    (myaddr,myport) = port_out.getsockname()
                except Exception:
                    pass
        except socket.error as e:
            if e.errno in [ errno.EAGAIN, errno.EWOULDBLOCK, errno.ECONNREFUSED ]:
                continue
            need_connect = True
            continue
        if myport == new_addr[1]:
            # data from ourselves, discard
            continue

        if len(data) < 10:
            continue
        magic, crc16, flags, message_id = struct.unpack("<HHHI", data[:10])
        if magic != MCAST_MAGIC:
            continue
        if crc16 != common.crc16_from_bytes(data[4:]):
            continue

        is_extended = (message_id & (1<<31)) != 0
        is_canfd = flags & MCAST_FLAG_CANFD != 0
        canid = message_id & 0x1FFFFFFF
        frame = CANFrame(canid, data[10:], is_extended, canfd=is_canfd)
        rx_queue.put_nowait(frame)


# UDP multicast CAN driver
#
class mcast(AbstractDriver):
    """
    Driver for multicast UDP CAN
    """

    def __init__(self, url, **kwargs):
        super(mcast, self).__init__()

        self._queue_lock = threading.RLock()       # Held for each queue operation, so close() can't shut a queue mid-use
        self._lifecycle_lock = threading.RLock()   # One close() at a time
        self._queue_ops_active = 0                 # Queue operations in progress (only ever on one thread at a time)
        self._close_deferred = False               # close() was called during a queue operation; it runs when that ends
        self._queues_closed = False                # Set once close() starts shutting the queues down
        self._queues_shutdown_complete = False
        self.rx_queue = ShutdownQueue(maxsize=RX_QUEUE_SIZE)
        self.tx_queue = ShutdownQueue(maxsize=TX_QUEUE_SIZE)
        self.exit_queue = ShutdownQueue(maxsize=1)
        # At interpreter exit multiprocessing joins the feeder thread of every queue we have written to.
        # If the IO process is gone and the pipe is full that join never returns; unsent frames are
        # worthless then, so let the exit discard them.
        self.tx_queue.cancel_join_thread()
        self.exit_queue.cancel_join_thread()

        self.proc = multiprocessing.Process(target=io_process, name='mcast_io_process',
                                            args=(url, self.tx_queue, self.rx_queue,
                                                  self.exit_queue, os.getpid()))
        self.proc.daemon = True
        self.proc.start()

    CLOSE_TIMEOUT_SEC = 2.0

    def close(self):
        # Called from a signal handler that interrupted receive() or send_frame() on this thread: that operation
        # holds _queue_lock until the handler returns, so shutting the queues down here would pull them out from
        # under it. Stop further queue use now and leave the close to the operation, which runs it as it unwinds.
        # A non-blocking acquire of the reentrant lock succeeds if it is free or held by this thread; an operation
        # in progress then can only be one this thread interrupted.
        if self._queue_lock.acquire(False):
            try:
                if self._queue_ops_active:
                    self._queues_closed = True
                    self._close_deferred = True
                    return
            finally:
                self._queue_lock.release()
        with self._lifecycle_lock:
            self._close_deferred = False
            self._close_locked()

    def _close_locked(self):
        # Each step records its progress, so a close() that was interrupted or timed out can be retried.
        proc = self.proc
        if proc is not None:
            # Not during interpreter shutdown (close() called from __del__): the first put starts the
            # queue's feeder thread, and starting a thread then blocks forever.
            if proc.is_alive() and not sys.is_finalizing():
                try:
                    self.exit_queue.put_nowait("QUIT")
                except queue.Full:
                    pass
            proc.join(self.CLOSE_TIMEOUT_SEC)
            if proc.is_alive():
                logger.warning('mcast IO process did not exit within %.1f s; terminating it', self.CLOSE_TIMEOUT_SEC)
                proc.terminate()
                proc.join(self.CLOSE_TIMEOUT_SEC)
            if proc.is_alive():
                # SIGTERM can be ignored or handled without exiting; an unjoined child would hang interpreter shutdown.
                logger.warning('mcast IO process survived terminate(); killing it')
                proc.kill()
                proc.join(self.CLOSE_TIMEOUT_SEC)
            if proc.is_alive():
                return      # Keep the queues open; a later close() tries again
            self.proc = None

        # The IO process is gone: discard unsent frames and stop the feeder threads, which may be blocked
        # writing into a full pipe, and close the pipes, so repeated open/close cycles don't leak them.
        if self._queues_shutdown_complete:
            return
        with self._queue_lock:
            # Waits for a send or receive in progress; later ones see the flag and leave the queues alone
            self._queues_closed = True
        if sys.is_finalizing():
            # close() from __del__ at interpreter exit: feeder threads may no longer run, so draining would only
            # wait out its timeout. The OS releases the pipes when the process exits.
            return
        stopped = [q.shutdown() for q in (self.tx_queue, self.exit_queue, self.rx_queue)]
        self._queues_shutdown_complete = all(stopped)
        if not self._queues_shutdown_complete:
            logger.warning('mcast: could not stop all queue feeder threads; their pipes stay open')

    def __del__(self):
        self.close()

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
                self.close()    # Requested while the operation ran (from a signal handler)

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
            if frame is not None:
                self._rx_hook(frame)
                return frame
            if not is_open:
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
        self._tx_hook(frame)        # May itself call close(); checked again below
        with self._queue_access() as is_open:
            if is_open:
                self.tx_queue.put_nowait(frame)
