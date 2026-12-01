"""Acceptance tests for MultiPeerIntake over real loopback UDP with manual ticks.

The main test reproduces the delivery scenario from the task brief:

* tick 130: only P/reading is pending -> one real probe to P;
* tick 131: R/reading, R/deadline (due 133) and Q/reading join -> the second
  slot goes to R (earliest pending deadline, name tie-break not needed yet);
* a P reply queued before advance(133) is stale (timeout=3) and must neither
  be stored nor consume the resend: P is probed again from a new return port;
* at the same tick, an old P reply on the new socket, a wrong-source reply and
  a bad packet are all ignored, while R's legal reply admits R/reading and
  the freed slot goes to Q; R/deadline terminates at its deadline;
* legal replies for P and Q current probes complete both deliveries;
* every accepted event lands exactly once with the exact converted interval.
"""
import socket
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import (
    MAX_EVENT_IDENTITIES,
    MAX_PEERS,
    MAX_PROBE_SENDS,
    REPLY,
    REQUEST,
    MultiPeerIntake,
    make_probe_reply,
)


def wait_until(predicate, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


class PeerNode:
    """A fixed-address loopback UDP peer that records requests and can reply."""

    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('127.0.0.1', 0))
        self.addr = self.sock.getsockname()
        self.requests = []
        self._stop = threading.Event()
        self.sock.settimeout(0.02)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.is_set():
            try:
                data, source = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            self.requests.append((data, source))

    def send(self, data, destination):
        self.sock.sendto(data, destination)

    def wait_requests(self, count):
        return wait_until(lambda: len(self.requests) >= count)

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self.sock.close()


class CountingFactory:
    """Real-socket factory that keeps every created socket for inspection."""

    def __init__(self):
        self.sockets = []

    def __call__(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sockets.append(sock)
        return sock

    def live(self):
        return [sock for sock in self.sockets if sock.fileno() != -1]


class MultiPeerAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._nodes = []
        self._rogue = None
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def make_peer(self):
        node = PeerNode()
        self._nodes.append(node)
        self.addCleanup(node.close)
        return node

    def rogue_socket(self):
        self._rogue = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._rogue.bind(('127.0.0.1', 0))
        self.addCleanup(self._rogue.close)
        return self._rogue

    def test_full_delivery_scenario_from_real_entries(self):
        p = self.make_peer()
        r = self.make_peer()
        q = self.make_peer()
        rogue = self.rogue_socket()
        factory = CountingFactory()
        db_path = Path(self._tmp.name) / 'multi.db'

        intake = MultiPeerIntake(
            db_path,
            {'P': p.addr, 'R': r.addr, 'Q': q.addr},
            bind_host='127.0.0.1',
            lifetime=60, max_age=20, probe_timeout=3,
            socket_factory=factory,
        )
        self.addCleanup(intake.close)

        # --- tick 130: only P/reading exists; submit never sends a probe. ---
        self.assertEqual(
            intake.submit('P', 'reading', 390, b'P-reading-payload', 150, 130),
            'pending')
        self.assertEqual(factory.sockets, [])

        intake.advance(130)
        self.assertTrue(p.wait_requests(1))
        self.assertEqual(p.requests[0][0], REQUEST)
        self.assertEqual(len(factory.live()), 1)
        p_first_source = p.requests[0][1]
        self.assertEqual(p_first_source, factory.sockets[0].getsockname())

        # --- tick 131: three more observations; second slot prefers R (D=133). ---
        self.assertEqual(
            intake.submit('R', 'reading', 290, b'R-reading', 150, 131), 'pending')
        self.assertEqual(
            intake.submit('R', 'deadline', 999, b'R-deadline', 133, 131), 'pending')
        self.assertEqual(
            intake.submit('Q', 'reading', 485, b'Q-reading', 150, 131), 'pending')

        intake.advance(131)
        self.assertTrue(r.wait_requests(1))
        wait_until(lambda: len(q.requests) == 0)
        self.assertEqual(len(factory.live()), 2)
        self.assertEqual(len(factory.sockets), 2)
        # P keeps its original probe/return address; R gets the second socket.
        self.assertEqual(p.requests[0][1], p_first_source)
        self.assertEqual(r.requests[0][1], factory.sockets[1].getsockname())
        self.assertEqual(q.requests, [])

        r_source = r.requests[0][1]
        r_request_bytes = r.requests[0][0]

        # --- Pre-queue P's first reply (old exchange, remote ticks 120/122). ---
        p_first_reply = make_probe_reply(p.requests[0][0], 120, 122)
        p.send(p_first_reply, p_first_source)
        wait_until(lambda: True, timeout=0.05)  # let the datagram queue land

        # --- advance(133): P's 130 probe is exactly at its timeout boundary. ---
        intake.advance(133)

        self.assertEqual(intake.status('R', 'deadline'), 'deadline')
        self.assertEqual(intake.status('P', 'reading'), 'pending')
        self.assertEqual(intake.status('R', 'reading'), 'pending')
        self.assertEqual(intake.status('Q', 'reading'), 'pending')
        # The stale reply stored nothing...
        self.assertEqual(intake.records(), ())
        # ...and did not consume the resend opportunity: P got a fresh request
        # from a brand-new return address.
        self.assertTrue(p.wait_requests(2))
        self.assertEqual(len(p.requests), 2)
        p_second_request, p_second_source = p.requests[1]
        self.assertEqual(p_second_request, REQUEST)
        self.assertNotEqual(p_second_source, p_first_source)
        self.assertEqual(p_second_source, factory.sockets[2].getsockname())
        self.assertEqual(len(factory.live()), 2)  # R socket + new P socket
        self.assertEqual({s.fileno() != -1 for s in factory.sockets[:1]}, {False})

        # --- Still tick 133: deliver the four hostile/legal datagrams. ---
        datagrams_between_calls = 0
        # 1) P's old reply bytes replayed to P's NEW request return address.
        p.send(p_first_reply, p_second_source)
        datagrams_between_calls += 1
        # 2) A well-formed reply from a non-configured source to P's new addr.
        rogue.sendto(REPLY.pack(200, 202), p_second_source)
        datagrams_between_calls += 1
        # 3) A bad frame to P's new request return address.
        p.send(b'bad-packet', p_second_source)
        datagrams_between_calls += 1
        # 4) R's legal reply for its current (started=131) request.
        r_legal_reply = make_probe_reply(r_request_bytes, 300, 301)
        r.send(r_legal_reply, r_source)
        datagrams_between_calls += 1
        self.assertLessEqual(datagrams_between_calls, 16)

        intake.advance(133)

        # R/reading is admitted with the exact converted whole interval...
        self.assertEqual(intake.status('R', 'reading'), 'accepted')
        # ...R/deadline terminated at its delivery deadline and never stored...
        self.assertEqual(intake.status('R', 'deadline'), 'deadline')
        # ...the three invalid P datagrams left P pending and kept its probe...
        self.assertEqual(intake.status('P', 'reading'), 'pending')
        self.assertEqual(intake.status('Q', 'reading'), 'pending')
        # ...and R's completed probe freed the slot, which went to Q.
        self.assertTrue(q.wait_requests(1))
        self.assertEqual(len(q.requests), 1)
        q_request, q_source = q.requests[0]
        self.assertEqual(q_request, REQUEST)
        self.assertEqual(q_source, factory.sockets[3].getsockname())
        # P must not have received a third request: its second probe is still live.
        wait_until(lambda: len(p.requests) == 2, timeout=0.1)
        self.assertEqual(len(p.requests), 2)
        self.assertEqual(len(factory.live()), 2)  # P(new) + Q
        # Only R's row exists so far.
        self.assertEqual(
            intake.records(),
            (('R', 'reading', b'R-reading', 121, 122),))

        # --- Deliver legal replies for P and Q CURRENT requests at tick 134. ---
        p_current_reply = make_probe_reply(p_second_request, 400, 400)
        p.send(p_current_reply, p_second_source)
        q_current_reply = make_probe_reply(q_request, 500, 500)
        q.send(q_current_reply, q_source)

        intake.advance(134)

        self.assertEqual(intake.status('P', 'reading'), 'accepted')
        self.assertEqual(intake.status('Q', 'reading'), 'accepted')
        self.assertEqual(intake.status('R', 'reading'), 'accepted')
        self.assertEqual(intake.status('R', 'deadline'), 'deadline')
        self.assertEqual(len(factory.live()), 0)  # every probe socket released

        expected_records = (
            ('R', 'reading', b'R-reading', 121, 122),
            ('P', 'reading', b'P-reading-payload', 123, 124),
            ('Q', 'reading', b'Q-reading', 118, 119),
        )
        self.assertEqual(intake.records(), expected_records)

        # Each valid event landed exactly once; a later idle advance changes nothing.
        import sqlite3
        with sqlite3.connect(db_path) as db:
            counts = dict(db.execute(
                'SELECT peer || "/" || event_id, COUNT(*) FROM accepted GROUP BY 1'))
        self.assertEqual(counts, {
            'R/reading': 1, 'P/reading': 1, 'Q/reading': 1})

        intake.advance(140)
        self.assertEqual(len(factory.sockets), 4)  # no new probes without pending events
        self.assertEqual(intake.records(), expected_records)

        # Idempotent duplicate with identical original values; modified copy rejected.
        self.assertEqual(
            intake.submit('P', 'reading', 390, b'P-reading-payload', 150, 140),
            'accepted')
        with self.assertRaises(ValueError):
            intake.submit('P', 'reading', 391, b'P-reading-payload', 150, 140)
        with self.assertRaises(ValueError):
            intake.submit('P', 'reading', 390, b'changed', 150, 140)
        self.assertEqual(intake.records(), expected_records)

        # Closing releases sockets but leaves committed records in the file.
        intake.close()
        self.assertEqual(factory.live(), [])
        self.assertEqual(intake.records(), expected_records)
        with self.assertRaises(RuntimeError):
            intake.advance(141)

    def test_legal_reply_behind_invalid_packets_is_still_drained(self):
        """Full non-blocking drain: invalid frames must not stop queue processing."""
        peer = self.make_peer()
        rogue = self.rogue_socket()
        factory = CountingFactory()
        intake = MultiPeerIntake(
            Path(self._tmp.name) / 'drain.db',
            {'P': peer.addr},
            bind_host='127.0.0.1',
            lifetime=30, max_age=10, probe_timeout=10,
            socket_factory=factory)
        self.addCleanup(intake.close)

        self.assertEqual(
            intake.submit('P', 'e', 200, b'z', 10 ** 12, 10), 'pending')
        intake.advance(10)
        self.assertTrue(peer.wait_requests(1))
        request, source = peer.requests[0]

        # Queue, before advance(12): bad frame, wrong-source valid frame,
        # another bad frame, and finally the legal reply for this exchange.
        peer.send(b'garbage-frame', source)
        rogue.sendto(REPLY.pack(1, 2), source)
        peer.send(b'!!', source)
        legal = make_probe_reply(request, 200, 201)  # Sample(10,200,201,12)
        peer.send(legal, source)

        intake.advance(12)

        # The legal reply is the last datagram in the queue but must be handled.
        self.assertEqual(intake.status('P', 'e'), 'accepted')
        self.assertEqual(intake.records(),
                         (('P', 'e', b'z', 10, 11),))
        self.assertEqual(factory.live(), [])  # completed probe socket released
        self.assertEqual(len(factory.sockets), 1)


class ValidationAndCapacityTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / 'v.db'
        self.peers = {'P': ('127.0.0.1', 10001)}

    def make_intake(self, **overrides):
        kwargs = dict(
            path=self.path, peers=self.peers, bind_host='127.0.0.1',
            lifetime=30, max_age=10, probe_timeout=3)
        kwargs.update(overrides)
        return MultiPeerIntake(**kwargs)

    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            self.make_intake(peers={})
        too_many = {f'P{i}': ('127.0.0.1', 20000 + i) for i in range(MAX_PEERS + 1)}
        with self.assertRaises(ValueError):
            self.make_intake(peers=too_many)
        with self.assertRaises(ValueError):
            self.make_intake(peers={'A': ('127.0.0.1', 1), 'B': ('127.0.0.1', 1)})
        with self.assertRaises(ValueError):
            self.make_intake(bind_host='not-an-ip')
        with self.assertRaises(ValueError):
            self.make_intake(lifetime=0)
        with self.assertRaises(ValueError):
            self.make_intake(max_age=31, lifetime=30)
        with self.assertRaises(ValueError):
            self.make_intake(probe_timeout=0)
        with self.assertRaises(ValueError):
            self.make_intake(peers={'': ('127.0.0.1', 1)})
        with self.assertRaises(ValueError):
            self.make_intake(peers={'x' * 65: ('127.0.0.1', 1)})
        with self.assertRaises(TypeError):
            self.make_intake(socket_factory=123)

    def test_submit_validation_and_capacity(self):
        intake = self.make_intake()
        self.addCleanup(intake.close)
        with self.assertRaises(ValueError):
            intake.submit('NOPE', 'e', 1, b'x', 100, 0)
        with self.assertRaises(ValueError):
            intake.submit('P', '', 1, b'x', 100, 0)
        with self.assertRaises(ValueError):
            intake.submit('P', 'e' * 65, 1, b'x', 100, 0)
        with self.assertRaises(ValueError):
            intake.submit('P', 'e', 1, b'x' * (64 * 1024 + 1), 100, 0)
        with self.assertRaises(ValueError):
            intake.submit('P', 'e', 1, b'x', 100, -1)
        with self.assertRaises(ValueError):
            intake.submit('P', 'e', 1, b'x', 100, 10 ** 12 + 1)
        # Reaching the delivery deadline at submission terminates as deadline.
        self.assertEqual(intake.submit('P', 'late', 1, b'x', 50, 60), 'deadline')
        # Caller-supplied local ticks may repeat but must never move backwards.
        intake.submit('P', 'first', 1, b'x', 10 ** 12, 60)
        with self.assertRaises(ValueError):
            intake.submit('P', 'second', 1, b'x', 10 ** 12, 59)

        fresh = self.make_intake(path=Path(self._tmp.name) / 'cap.db')
        self.addCleanup(fresh.close)
        for i in range(MAX_EVENT_IDENTITIES):
            self.assertEqual(
                fresh.submit('P', f'e{i}', i, b'x', 10 ** 12, 0), 'pending')
        with self.assertRaises(ValueError):
            fresh.submit('P', 'overflow', 0, b'x', 10 ** 12, 0)
        # Same identity/value is idempotent even at capacity.
        self.assertEqual(
            fresh.submit('P', 'e0', 0, b'x', 10 ** 12, 0), 'pending')

    def test_status_unknown_identity(self):
        intake = self.make_intake()
        self.addCleanup(intake.close)
        with self.assertRaises(KeyError):
            intake.status('P', 'missing')

    def test_string_peer_address_form_normalizes(self):
        intake = self.make_intake(peers={'P': '127.0.0.1:40001'})
        self.addCleanup(intake.close)
        self.assertEqual(intake._peers, {'P': ('127.0.0.1', 40001)})
        with self.assertRaises(ValueError):
            self.make_intake(peers={'P': 'not-an-address'})

    def test_make_probe_reply_rejects_unknown_request(self):
        with self.assertRaises(ValueError):
            make_probe_reply(b'tick-v2', 1, 2)
        reply = make_probe_reply(REQUEST, 7, 9)
        self.assertEqual(reply, REPLY.pack(7, 9))
        self.assertEqual(len(reply), REPLY.size)


class FakeSocket:
    def __init__(self, factory):
        self.factory = factory
        self.bound = None
        self.sent = []
        self.closed = False

    def bind(self, address):
        self.bound = address

    def setblocking(self, flag):
        pass

    def sendto(self, data, address):
        if self.closed:
            raise OSError('socket closed')
        self.sent.append((data, address))
        return len(data)

    def recvfrom(self, bufsize):
        raise BlockingIOError()

    def close(self):
        self.closed = True

    def fileno(self):
        return -1 if self.closed else 5


class FakeFactory:
    def __init__(self):
        self.sockets = []

    def __call__(self):
        sock = FakeSocket(self)
        self.sockets.append(sock)
        return sock


class SchedulingAndProbeCapTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def test_submit_does_not_probe_and_slots_follow_deadline_then_name(self):
        factory = FakeFactory()
        intake = MultiPeerIntake(
            Path(self._tmp.name) / 'sched.db',
            {'P': ('127.0.0.1', 1), 'R': ('127.0.0.1', 2), 'Q': ('127.0.0.1', 3)},
            bind_host='127.0.0.1', lifetime=100, max_age=10, probe_timeout=10,
            socket_factory=factory)
        self.addCleanup(intake.close)
        intake.submit('P', 'e', 1, b'p', 200, 0)
        intake.submit('R', 'e', 1, b'r', 100, 0)
        intake.submit('Q', 'e', 1, b'q', 150, 0)
        self.assertEqual(factory.sockets, [])

        intake.advance(0)
        self.assertEqual(len(factory.sockets), 2)
        self.assertEqual(len(intake._open_sockets), 2)
        # Earliest deadline R(100), then Q(150); P(200) waits.
        self.assertEqual([s.sent[0][1] for s in factory.sockets],
                         [('127.0.0.1', 2), ('127.0.0.1', 3)])
        self.assertEqual(intake.status('P', 'e'), 'pending')

    def test_global_probe_send_cap_is_64_but_processing_continues(self):
        factory = FakeFactory()
        intake = MultiPeerIntake(
            Path(self._tmp.name) / 'probe-cap.db',
            {'P': ('127.0.0.1', 10001)},
            bind_host='127.0.0.1', lifetime=10 ** 12, max_age=100,
            probe_timeout=1, socket_factory=factory)
        self.addCleanup(intake.close)
        intake.submit('P', 'e', 0, b'x', 10 ** 12, 0)

        now = 0
        for _ in range(70):
            intake.advance(now)
            now += 2

        self.assertEqual(len(factory.sockets), MAX_PROBE_SENDS)
        self.assertEqual(sum(len(s.sent) for s in factory.sockets), MAX_PROBE_SENDS)
        self.assertTrue(all(len(s.sent) == 1 and s.sent[0][0] == REQUEST
                            for s in factory.sockets))
        # Every expired probe socket was released; cap stops further opens.
        self.assertEqual(intake._open_sockets, set())
        self.assertTrue(all(s.closed for s in factory.sockets))
        self.assertEqual(intake.status('P', 'e'), 'pending')


class CalibrationIsolationTests(unittest.TestCase):
    """A contradictory sample voids only that peer's calibration."""

    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.p = PeerNode()
        self.r = PeerNode()
        self.addCleanup(self.p.close)
        self.addCleanup(self.r.close)

    def test_contradiction_invalidates_one_peer_only(self):
        intake = MultiPeerIntake(
            Path(self._tmp.name) / 'iso.db',
            {'P': self.p.addr, 'R': self.r.addr},
            bind_host='127.0.0.1', lifetime=100, max_age=20, probe_timeout=30)
        self.addCleanup(intake.close)

        # tick 10: both peers get a probe (two global slots).
        intake.submit('P', 'first', 995, b'P-first', 10 ** 12, 10)
        intake.submit('R', 'first', 1995, b'R-first', 10 ** 12, 10)
        intake.advance(10)
        self.assertTrue(self.p.wait_requests(1))
        self.assertTrue(self.r.wait_requests(1))

        # tick 20: broad-ish consistent samples.
        self.p.send(make_probe_reply(self.p.requests[0][0], 1000, 1005),
                    self.p.requests[0][1])
        self.r.send(make_probe_reply(self.r.requests[0][0], 2000, 2005),
                    self.r.requests[0][1])
        intake.advance(20)

        self.assertEqual(intake.status('P', 'first'), 'accepted')
        self.assertEqual(intake.status('R', 'first'), 'accepted')
        self.assertEqual(intake.records(), (
            ('P', 'first', b'P-first', 5, 10),
            ('R', 'first', b'R-first', 5, 10),
        ))
        self.assertEqual(len(intake._calibrations['P']._samples), 1)
        self.assertEqual(len(intake._calibrations['R']._samples), 1)

        # A second P observation sits on the boundary under the old calibration.
        self.assertEqual(
            intake.submit('P', 'second', 989, b'P-second', 10 ** 12, 20),
            'pending')
        intake.advance(20)  # same tick is allowed; fills P's new probe
        self.assertTrue(self.p.wait_requests(2))
        p_req2, p_src2 = self.p.requests[1]

        # A sample whose interval contradicts P's current calibration.
        self.p.send(make_probe_reply(p_req2, 5000, 5002), p_src2)
        intake.advance(25)
        self.assertEqual(intake.status('P', 'second'), 'pending')
        self.assertEqual(intake._calibrations['P']._samples, [])  # P voided
        self.assertEqual(len(intake._calibrations['R']._samples), 1)  # R intact
        # Existing committed rows (including P's first) remain valid.
        self.assertEqual(intake.records(), (
            ('P', 'first', b'P-first', 5, 10),
            ('R', 'first', b'R-first', 5, 10),
        ))

        # The replacement probe rebuilds P's calibration and delivers second.
        # Sample(25, 1004, 1006, 30) bounds offsets to [976, 979], which maps
        # P/second's remote tick 989 to the local interval [10, 13].
        self.assertTrue(self.p.wait_requests(3))
        p_req3, p_src3 = self.p.requests[2]
        self.p.send(make_probe_reply(p_req3, 1004, 1006), p_src3)
        intake.advance(30)
        self.assertEqual(intake.status('P', 'second'), 'accepted')
        self.assertEqual(intake.records(), (
            ('P', 'first', b'P-first', 5, 10),
            ('R', 'first', b'R-first', 5, 10),
            ('P', 'second', b'P-second', 10, 13),
        ))


if __name__ == '__main__':
    unittest.main(verbosity=2)
