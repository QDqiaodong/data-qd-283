"""Calibrate independent tick domains and admit only provably fresh events."""
import ipaddress
import sqlite3
import struct
import socket
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass


REPLY = struct.Struct('!QQ')
REQUEST = b'tick-v1'


MAX_PEERS = 16
MAX_EVENT_IDENTITIES = 64
MAX_PROBE_SENDS = 64
MAX_NAME_LENGTH = 64
MAX_PAYLOAD_BYTES = 64 * 1024
TICK_LIMIT = 10 ** 12

STATUS_PENDING = 'pending'
STATUS_ACCEPTED = 'accepted'
STATUS_EXPIRED = 'expired'
STATUS_FUTURE = 'future'
STATUS_DEADLINE = 'deadline'


def default_socket_factory():
    """Create one real, unbound IPv4 UDP socket (the standard-library default)."""
    return socket.socket(socket.AF_INET, socket.SOCK_DGRAM)


@dataclass(frozen=True)
class Sample:
    started: int
    remote_received: int
    remote_sent: int
    finished: int

    def offset(self):
        low = self.remote_sent - self.finished
        high = self.remote_received - self.started
        if not (self.started <= self.finished and self.remote_received <= self.remote_sent and low <= high):
            raise ValueError('inconsistent exchange timestamps')
        return low, high


def reply(peer, clock):
    if peer.recv(64) != REQUEST:
        raise ValueError('unsupported clock request')
    received = clock()
    peer.send(REPLY.pack(received, clock()))


def make_probe_reply(request, remote_received, remote_sent):
    """Convert a raw probe request and the peer's two ticks into raw reply bytes.

    The peer can send the returned datagram back to the source address of the
    request it received.  Only the protocol's own request framing is recognized.
    """
    if bytes(request) != REQUEST:
        raise ValueError('unrecognized clock request')
    return REPLY.pack(remote_received, remote_sent)


def probe(peer, clock):
    started = clock()
    peer.send(REQUEST)
    frame = peer.recv(REPLY.size + 1)
    finished = clock()
    if len(frame) != REPLY.size:
        raise ValueError('invalid clock response')
    remote_received, remote_sent = REPLY.unpack(frame)
    return Sample(started, remote_received, remote_sent, finished)


class Calibration:
    def __init__(self, lifetime, capacity=8):
        if lifetime <= 0 or capacity <= 0:
            raise ValueError('positive lifetime and capacity required')
        self.lifetime = lifetime
        self.capacity = capacity
        self._samples = []
        self._last = None

    def _prune(self, now):
        if self._last is not None and now < self._last:
            raise ValueError('local clock moved backwards')
        self._last = now
        self._samples = [(at, low, high) for at, low, high in self._samples if now - at < self.lifetime]

    def _bounds(self):
        return max(low for _, low, _ in self._samples), min(high for _, _, high in self._samples)

    def observe(self, sample):
        low, high = sample.offset()
        self._prune(sample.finished)
        if self._samples:
            current_low, current_high = self._bounds()
            if low > current_high or high < current_low:
                self._samples.clear()
                raise ValueError('clock discontinuity invalidated calibration')
        self._samples.append((sample.finished, low, high))
        self._samples = self._samples[-self.capacity:]
        return self._bounds()

    def local_window(self, remote_time, now):
        self._prune(now)
        if not self._samples:
            return None
        low, high = self._bounds()
        return remote_time - high, remote_time - low


class Collector:
    def __init__(self, path, calibration, max_age):
        if not 0 < max_age <= calibration.lifetime:
            raise ValueError('max_age must fit the calibration lifetime')
        self.path = path
        self.calibration = calibration
        self.max_age = max_age
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS accepted (payload BLOB NOT NULL, '
                       'earliest INTEGER NOT NULL, latest INTEGER NOT NULL)')

    def ingest(self, remote_time, payload, now):
        window = self.calibration.local_window(remote_time, now)
        if window is None:
            return 'uncalibrated'
        earliest, latest = window
        if latest < now - self.max_age:
            return 'expired'
        if earliest > now:
            return 'future'
        if earliest < now - self.max_age or latest > now:
            return 'uncertain'
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute('INSERT INTO accepted VALUES (?,?,?)', (bytes(payload), earliest, latest))
        return 'accepted'

    def records(self):
        with closing(sqlite3.connect(self.path)) as db:
            return tuple(db.execute('SELECT payload, earliest, latest FROM accepted ORDER BY rowid'))


def _check_name(name):
    if not isinstance(name, str) or not (1 <= len(name) <= MAX_NAME_LENGTH):
        raise ValueError('names must be 1..64 characters')
    return name


def _check_tick(value, label):
    if isinstance(value, bool) or not isinstance(value, int) or not (0 <= value <= TICK_LIMIT):
        raise ValueError(f'{label} must be an integer tick in [0, {TICK_LIMIT}]')
    return value


def _normalize_peer_address(address):
    """Normalize a fixed IPv4 UDP endpoint to a comparable ``(ip, port)`` tuple."""
    if isinstance(address, str):
        host, port_text = address.rsplit(':', 1)
        port = int(port_text)
    else:
        try:
            host, port = address
        except (TypeError, ValueError) as exc:
            raise ValueError('peer address must be an (ipv4, port) pair') from exc
    ip = str(ipaddress.IPv4Address(host))
    if isinstance(port, bool) or not isinstance(port, int) or not (0 < port <= 65535):
        raise ValueError('peer UDP port must be an integer in 1..65535')
    return ip, port


@dataclass
class _Event:
    peer: str
    event_id: str
    remote_time: int
    payload: bytes
    deliver_by: int
    status: str = STATUS_PENDING


@dataclass
class _Request:
    peer: str
    sock: object
    started: int
    state: str = 'active'  # active | completed | expired | cancelled


class MultiPeerIntake:
    """Serve several independent-clock peers through at most two live probes.

    Each identity is ``(peer, event_id)``.  Probes are only emitted from
    :meth:`advance`; :meth:`submit` only records and evaluates an observation.
    Every peer keeps its own :class:`Calibration` built from its own replies.
    """

    def __init__(self, path, peers, *, bind_host, lifetime, max_age, probe_timeout,
                 socket_factory=default_socket_factory):
        if isinstance(lifetime, bool) or not isinstance(lifetime, int) or lifetime <= 0:
            raise ValueError('lifetime must be a positive integer')
        if isinstance(max_age, bool) or not isinstance(max_age, int) or max_age <= 0:
            raise ValueError('max_age must be a positive integer')
        if not 0 < max_age <= lifetime:
            raise ValueError('max_age must fit the calibration lifetime')
        if isinstance(probe_timeout, bool) or not isinstance(probe_timeout, int) or probe_timeout <= 0:
            raise ValueError('probe_timeout must be a positive integer')
        try:
            bind_ip = str(ipaddress.IPv4Address(bind_host))
        except (TypeError, ValueError) as exc:
            raise ValueError('bind_host must be a local IPv4 address') from exc

        if not isinstance(peers, Mapping) or len(peers) == 0:
            raise ValueError('peers must be a non-empty mapping of peer name to UDP address')
        if len(peers) > MAX_PEERS:
            raise ValueError(f'at most {MAX_PEERS} peers may be configured')

        normalized = {}
        seen_addresses = set()
        for name, address in peers.items():
            _check_name(name)
            endpoint = _normalize_peer_address(address)
            if endpoint in seen_addresses:
                raise ValueError('configured peer IPv4 UDP addresses must be distinct')
            seen_addresses.add(endpoint)
            normalized[name] = endpoint

        if not callable(socket_factory):
            raise TypeError('socket_factory must be callable')

        self.path = path
        self.bind_host = bind_ip
        self.lifetime = lifetime
        self.max_age = max_age
        self.probe_timeout = probe_timeout
        self._peers = dict(normalized)
        self._socket_factory = socket_factory

        # One independent calibration domain per configured peer.
        self._calibrations = {name: Calibration(lifetime) for name in self._peers}
        self._events = {}
        self._requests = []
        self._open_sockets = set()
        self._probes_sent = 0
        self._last_now = None
        self._closed = False

        self._db = sqlite3.connect(path)
        self._db.execute(
            'CREATE TABLE IF NOT EXISTS accepted ('
            'peer TEXT NOT NULL, event_id TEXT NOT NULL, '
            'payload BLOB NOT NULL, earliest INTEGER NOT NULL, latest INTEGER NOT NULL, '
            'PRIMARY KEY (peer, event_id))')
        self._db.commit()

    # ------------------------------------------------------------------ public

    def submit(self, peer, event_id, remote_time, payload, deliver_by, now):
        """Record an observation and return its current status."""
        if self._closed:
            raise RuntimeError('MultiPeerIntake is closed')
        _check_name(peer)
        if peer not in self._peers:
            raise ValueError(f'unknown peer: {peer!r}')
        _check_name(event_id)
        _check_tick(remote_time, 'remote_time')
        _check_tick(deliver_by, 'deliver_by')
        _check_tick(now, 'now')
        self._advance_clock(now)

        try:
            data = bytes(payload)
        except (TypeError, ValueError) as exc:
            raise ValueError('payload must be bytes-like') from exc
        if len(data) > MAX_PAYLOAD_BYTES:
            raise ValueError(f'payload exceeds {MAX_PAYLOAD_BYTES} bytes')

        key = (peer, event_id)
        existing = self._events.get(key)
        if existing is not None:
            if (existing.remote_time != remote_time
                    or existing.payload != data
                    or existing.deliver_by != deliver_by):
                raise ValueError('identity already submitted with different values')
            self._evaluate(existing, now)
            return existing.status

        if len(self._events) >= MAX_EVENT_IDENTITIES:
            raise ValueError(f'at most {MAX_EVENT_IDENTITIES} distinct event identities may be submitted')

        event = _Event(peer, event_id, remote_time, data, deliver_by)
        self._events[key] = event
        self._evaluate(event, now)
        return event.status

    def status(self, peer, event_id):
        """Return the current status of a previously submitted event."""
        event = self._events.get((peer, event_id))
        if event is None:
            raise KeyError((peer, event_id))
        return event.status

    def records(self):
        """Return all admitted rows as ``(peer, event_id, payload, earliest, latest)``."""
        query = ('SELECT peer, event_id, payload, earliest, latest '
                 'FROM accepted ORDER BY rowid')
        if self._db is not None:
            return tuple(self._db.execute(query))
        with closing(sqlite3.connect(self.path)) as db:
            return tuple(db.execute(query))

    def advance(self, now):
        """Process deadlines, drain queued replies and schedule probes at tick ``now``."""
        if self._closed:
            raise RuntimeError('MultiPeerIntake is closed')
        _check_tick(now, 'now')
        self._advance_clock(now)

        # 1. Events whose delivery deadline is reached at the call start terminate
        #    first, together with requests whose timeout has elapsed.
        for event in self._events.values():
            if event.status == STATUS_PENDING and now >= event.deliver_by:
                event.status = STATUS_DEADLINE

        for request in self._requests:
            if request.state == 'active' and now >= request.started + self.probe_timeout:
                request.state = 'expired'

        # 2. A peer without any pending event loses its in-flight request before
        #    its receive queue is drained; replies of dead requests are discarded.
        pending_peers = self._pending_peers()
        for request in self._requests:
            if request.state == 'active' and request.peer not in pending_peers:
                request.state = 'cancelled'

        self._drain_queued_replies(now)

        surviving = []
        for request in self._requests:
            if request.state == 'active':
                surviving.append(request)
            else:
                self._close_socket(request.sock)
                request.sock = None
        self._requests = surviving

        # 3. Re-review deferred events with the calibration evidence gathered above.
        #    Deadline termination already won for this fixed tick.
        for event in self._events.values():
            if event.status == STATUS_PENDING:
                self._evaluate(event, now)

        # 4. Any peer whose events all terminated gives back its probe slot.
        pending_peers = self._pending_peers()
        surviving = []
        for request in self._requests:
            if request.state == 'active' and request.peer not in pending_peers:
                request.state = 'cancelled'
                self._close_socket(request.sock)
                request.sock = None
            else:
                surviving.append(request)
        self._requests = surviving

        # 5. Fill the global two-probe budget from peers that still need a probe,
        #    earliest pending deadline first, then peer name.
        self._fill_probes(now)

    def close(self):
        """Close every probe socket and the database connection.

        Committed records stay in the SQLite file and remain readable via
        :meth:`records`.
        """
        if self._closed:
            return
        self._closed = True
        for request in self._requests:
            if request.sock is not None:
                self._close_socket(request.sock)
                request.sock = None
        self._requests.clear()
        for sock in list(self._open_sockets):
            self._close_socket(sock)
        self._open_sockets.clear()
        if self._db is not None:
            self._db.close()
            self._db = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    # ------------------------------------------------------------- internals

    def _advance_clock(self, now):
        if self._last_now is not None and now < self._last_now:
            raise ValueError('local clock moved backwards')
        self._last_now = now

    def _pending_peers(self):
        return {event.peer for event in self._events.values()
                if event.status == STATUS_PENDING}

    def _open_socket(self):
        if len(self._open_sockets) >= 2:
            raise RuntimeError('at most two intake UDP sockets may be open')
        sock = self._socket_factory()
        try:
            sock.bind((self.bind_host, 0))
            sock.setblocking(False)
        except BaseException:
            try:
                sock.close()
            except OSError:
                pass
            raise
        self._open_sockets.add(sock)
        return sock

    def _close_socket(self, sock):
        if sock is None:
            return
        self._open_sockets.discard(sock)
        try:
            sock.close()
        except OSError:
            pass

    def _fill_probes(self, now):
        earliest_deadline = {}
        for event in self._events.values():
            if event.status != STATUS_PENDING:
                continue
            current = earliest_deadline.get(event.peer)
            if current is None or event.deliver_by < current:
                earliest_deadline[event.peer] = event.deliver_by

        active_peers = {request.peer for request in self._requests
                        if request.state == 'active'}
        candidates = [(deadline, name) for name, deadline in earliest_deadline.items()
                      if name not in active_peers]
        candidates.sort(key=lambda item: (item[0], item[1]))

        while (len(self._requests) < 2 and candidates
               and self._probes_sent < MAX_PROBE_SENDS):
            _, peer = candidates.pop(0)
            sock = self._open_socket()
            try:
                sock.sendto(REQUEST, self._peers[peer])
            except OSError:
                # No probe actually left the collector; release the socket and
                # let another candidate take the slot.
                self._close_socket(sock)
                continue
            self._requests.append(_Request(peer=peer, sock=sock, started=now))
            self._probes_sent += 1

    def _drain_queued_replies(self, now):
        # Non-blocking drain of every queue that belongs to a live request.
        # Reading until EAGAIN (rather than one datagram per call) ensures a
        # legal reply queued behind invalid packets is still handled this call.
        for request in self._requests:
            sock = request.sock
            if sock is None:
                continue
            while True:
                try:
                    frame, source = sock.recvfrom(REPLY.size + 1)
                except BlockingIOError:
                    break
                except OSError:
                    break
                self._handle_datagram(request, frame, source, now)

    def _handle_datagram(self, request, frame, source, now):
        # Replies of completed, expired or cancelled exchanges are never samples
        # for any current or future request.
        if request.state != 'active':
            return

        expected = self._peers[request.peer]
        if not self._source_matches(source, expected):
            return  # wrong source: evidence and slot unchanged

        if len(frame) != REPLY.size:
            return  # bad frame: evidence and slot unchanged

        try:
            remote_received, remote_sent = REPLY.unpack(frame)
            sample = Sample(request.started, remote_received, remote_sent, now)
            sample.offset()  # original four-point exchange constraints
        except (struct.error, ValueError):
            return  # inconsistent timestamps / malformed reply

        try:
            self._calibrations[request.peer].observe(sample)
        except ValueError:
            # A contradictory sample invalidates this peer's calibration using
            # the existing Calibration semantics (its samples were cleared).
            # Other peers' calibrations and committed rows are untouched.
            pass

        # The exchange received its reply; the probe slot is released.
        request.state = 'completed'

    @staticmethod
    def _source_matches(source, expected):
        try:
            host, port = source
            return str(ipaddress.IPv4Address(host)) == expected[0] and int(port) == expected[1]
        except (TypeError, ValueError):
            return False

    def _evaluate(self, event, now):
        if event.status != STATUS_PENDING:
            return event.status
        if now >= event.deliver_by:
            event.status = STATUS_DEADLINE
            return event.status

        window = self._calibrations[event.peer].local_window(event.remote_time, now)
        if window is None:
            return STATUS_PENDING

        earliest, latest = window
        # Exact continuation of Collector.ingest's whole-interval judgment.
        if latest < now - self.max_age:
            event.status = STATUS_EXPIRED
            return event.status
        if earliest > now:
            event.status = STATUS_FUTURE
            return event.status
        if earliest < now - self.max_age or latest > now:
            return STATUS_PENDING

        event.status = STATUS_ACCEPTED
        self._db.execute(
            'INSERT INTO accepted (peer, event_id, payload, earliest, latest) '
            'VALUES (?, ?, ?, ?, ?)',
            (event.peer, event.event_id, event.payload, earliest, latest))
        self._db.commit()
        return event.status
