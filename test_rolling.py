"""Acceptance tests for rolling_intake.RollingIntake.

The main test reproduces the handover scenario from the task brief over real
loopback UDP with manual ticks and the brief's parameters
(``probe_timeout=6, max_age=25, lifetime=60``):

* tick 100 submits P/base (remote 300) and S/rollback (895); advance(100)
  gives each one original probe; P answers (304, 306) and advance(104)
  admits P/base as [96, 98];
* at tick 104 Q/queued (495, due 120) and R/late (696, due 125) join and the
  freed slot goes to Q;
* the first candidate is killed inside the permit hook (which still returns
  True): promote returns False, the candidate is reaped, active_pid stays the
  original; the old worker drains S's original-endpoint reply (900, 901) at
  advance(105) and delivers S/rollback [95, 99] and S/after_failure [97, 101]
  without a new S probe; the freed slot probes R;
* the second candidate takes over after Q's (500, 501) reply is sent to Q's
  original endpoint inside the permit; advance(108) delivers the three Q
  identities in submission order with [99, 102], [102, 105], [103, 106];
  P/after_switch (308) is admitted immediately as [104, 106];
* R's old-request reply (702, 703) arrives before advance(111) exactly at
  the timeout boundary and is discarded; R gets a fresh probe and answers
  (705, 706); advance(112) stores exactly one R/late row as [102, 102];
* close reaps the active process and an independent SQLite connection reads
  all nine delivered rows with original bytes and order.

A separate instance proves the 64-probe cumulative quota is shared across
generations (63 sends before the switch, only the 64th afterwards).
"""
import os
import signal
import socket
import sqlite3
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

import rolling_intake
from clock_gate import REQUEST, CohortReader, make_probe_reply
from rolling_intake import RollingIntake


def wait_until(predicate, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def pid_reaped(pid, timeout=3.0):
    """True once the pid no longer exists (our supervisor reaped it)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        time.sleep(0.02)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def pid_state(pid):
    """Return the /proc/<pid> state character, or None when gone."""
    try:
        with open(f'/proc/{pid}/stat', 'rb') as handle:
            data = handle.read()
    except FileNotFoundError:
        return None
    # comm itself may contain spaces/parentheses; the state is the first
    # token after the final ')'.
    return data[data.rfind(b')') + 2:].split()[0].decode()


class PeerNode:
    """Fixed-address loopback UDP peer that records every request."""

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

    def settle(self, seconds=0.25):
        time.sleep(seconds)

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self.sock.close()


BIG_DEADLINE = 10 ** 12


class BriefScenarioTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self._nodes = []

    def make_peer(self):
        node = PeerNode()
        self._nodes.append(node)
        self.addCleanup(node.close)
        return node

    def test_rollback_then_successful_takeover_full_brief_scenario(self):
        p = self.make_peer()
        s = self.make_peer()
        q = self.make_peer()
        r = self.make_peer()
        db_path = Path(self._tmp.name) / 'rolling.db'

        ri = RollingIntake(
            db_path,
            {'P': p.addr, 'S': s.addr, 'Q': q.addr, 'R': r.addr},
            bind_host='127.0.0.1',
            lifetime=60, max_age=25, probe_timeout=6,
        )
        self.addCleanup(ri.close)
        old_pid = ri.active_pid
        self.assertIsInstance(old_pid, int)

        # --- tick 100: P/base and S/rollback; advance sends both probes. ---
        self.assertEqual(
            ri.submit('P', 'base', 300, b'P-base', BIG_DEADLINE, now=100),
            'pending')
        self.assertEqual(
            ri.submit('S', 'rollback', 895, b'S-rollback', BIG_DEADLINE, now=100),
            'pending')
        ri.advance(100)
        self.assertTrue(p.wait_requests(1))
        self.assertTrue(s.wait_requests(1))
        self.assertEqual(p.requests[0][0], REQUEST)
        self.assertEqual(s.requests[0][0], REQUEST)
        p_first_source = p.requests[0][1]
        s_first_source = s.requests[0][1]

        # --- P answers (304, 306); advance(104) admits P/base [96, 98]. ---
        p.send(make_probe_reply(p.requests[0][0], 304, 306), p_first_source)
        ri.advance(104)
        self.assertEqual(ri.status('P', 'base'), 'accepted')
        records = {(peer, eid): (lo, hi)
                   for peer, eid, _payload, lo, hi in ri.records()}
        self.assertEqual(records[('P', 'base')], (96, 98))

        # --- tick 104: Q/queued (D=120) and R/late (D=125); Q wins slot. ---
        self.assertEqual(
            ri.submit('Q', 'queued', 495, b'Q-queued', 120, now=104),
            'pending')
        self.assertEqual(
            ri.submit('R', 'late', 696, b'R-late', 125, now=104),
            'pending')
        ri.advance(104)
        self.assertTrue(q.wait_requests(1))
        q_first_request, q_first_source = q.requests[0]
        # R has not received anything yet; the single free slot went to Q.
        r.settle(0.2)
        self.assertEqual(r.requests, [])
        self.assertEqual(len(q.requests), 1)

        # ======================= candidate death -> rollback ===============
        pid1 = ri.prepare_replacement()
        self.assertIsInstance(pid1, int)
        self.assertNotEqual(pid1, old_pid)
        self.assertEqual(ri.active_pid, old_pid)

        # The old process keeps accepting identities while the candidate waits.
        self.assertEqual(
            ri.submit('P', 'after_prepare', 305, b'P-after-prepare',
                      BIG_DEADLINE, now=105),
            'accepted')  # existing P calibration maps 305 -> [101, 103]
        self.assertEqual(
            ri.submit('Q', 'joined', 498, b'Q-joined', BIG_DEADLINE, now=105),
            'pending')  # Q has no calibration yet

        def permit_kills_candidate(pid):
            # Authorization hook delivers S's answer to the ORIGINAL request
            # source, then terminates the candidate and confirms it stopped.
            s.send(make_probe_reply(s.requests[0][0], 900, 901),
                   s_first_source)
            time.sleep(0.05)  # let the loopback datagram queue land
            os.kill(pid, signal.SIGKILL)
            self.assertTrue(
                wait_until(lambda: pid_state(pid) in ('Z', None), timeout=2.0))
            return True  # hook reports authorized despite the kill

        self.assertFalse(ri.promote(pid1, permit=permit_kills_candidate))
        # Failed candidate is reaped; the original active process remains.
        self.assertTrue(pid_reaped(pid1))
        self.assertEqual(ri.active_pid, old_pid)
        # The candidate slot is clear: a bogus/old pid is rejected, and a
        # fresh preparation is possible later.
        with self.assertRaises(ValueError):
            ri.promote(pid1)

        # --- S/after_failure joins; advance(105) completes both S events ---
        # from the original S-endpoint reply; no extra S probe is sent.
        self.assertEqual(
            ri.submit('S', 'after_failure', 897, b'S-after-failure',
                      BIG_DEADLINE, now=105),
            'pending')
        ri.advance(105)

        self.assertEqual(ri.status('S', 'rollback'), 'accepted')
        self.assertEqual(ri.status('S', 'after_failure'), 'accepted')
        self.assertEqual(ri.status('Q', 'queued'), 'pending')
        self.assertEqual(ri.status('Q', 'joined'), 'pending')
        self.assertEqual(ri.status('R', 'late'), 'pending')

        records = {(peer, eid): (lo, hi)
                   for peer, eid, _payload, lo, hi in ri.records()}
        self.assertEqual(records[('S', 'rollback')], (95, 99))
        self.assertEqual(records[('S', 'after_failure')], (97, 101))
        self.assertEqual(records[('P', 'after_prepare')], (101, 103))

        # S got exactly its original probe (the one whose reply completed both
        # S identities); the freed slot went to R; Q keeps its original probe.
        s.settle(0.3)
        self.assertEqual(len(s.requests), 1)
        self.assertTrue(r.wait_requests(1))
        self.assertEqual(len(r.requests), 1)
        r_first_request, r_first_source = r.requests[0]
        q.settle(0.3)
        self.assertEqual(len(q.requests), 1)

        # ======================= queue continues via takeover ===============
        pid2 = ri.prepare_replacement()
        self.assertNotEqual(pid2, pid1)
        self.assertEqual(ri.active_pid, old_pid)

        # The old active process still receives new identities after the
        # second candidate is prepared.
        self.assertEqual(
            ri.submit('Q', 'before_switch', 499, b'Q-before-switch',
                      BIG_DEADLINE, now=106),
            'pending')

        def permit_allows_switch(pid):
            # Answer Q's ORIGINAL probe (started 104) at its original return
            # endpoint during authorization; the reply must cross the switch.
            q.send(make_probe_reply(q_first_request, 500, 501),
                   q_first_source)
            time.sleep(0.05)
            return True

        self.assertTrue(ri.promote(pid2, permit=permit_allows_switch))
        self.assertEqual(ri.active_pid, pid2)
        self.assertNotEqual(pid2, old_pid)
        # The previous worker exited and was reaped before promote returned.
        self.assertTrue(pid_reaped(old_pid))
        self.assertFalse(pid_reaped(pid2, timeout=0.2))  # still serving

        # New process advances the tick and drains the crossing Q reply.
        ri.advance(108)
        self.assertEqual(ri.status('Q', 'queued'), 'accepted')
        self.assertEqual(ri.status('Q', 'joined'), 'accepted')
        self.assertEqual(ri.status('Q', 'before_switch'), 'accepted')

        ordered = ri.records()
        q_rows = [(eid, lo, hi) for peer, eid, _b, lo, hi in ordered
                  if peer == 'Q']
        self.assertEqual(q_rows, [
            ('queued', 99, 102),
            ('joined', 102, 105),
            ('before_switch', 103, 106),
        ])
        # The Q device side still saw only the original probe.
        q.settle(0.2)
        self.assertEqual(len(q.requests), 1)

        # Calibration and DB continuity: P/after_switch is admitted at once
        # by the NEW process using the transferred P calibration.
        self.assertEqual(
            ri.submit('P', 'after_switch', 308, b'P-after-switch',
                      BIG_DEADLINE, now=108),
            'accepted')
        records = {(peer, eid): (lo, hi)
                   for peer, eid, _payload, lo, hi in ri.records()}
        self.assertEqual(records[('P', 'after_switch')], (104, 106))

        # --- R's old-request reply (702, 703) just misses the timeout at 111.
        r.send(make_probe_reply(r_first_request, 702, 703), r_first_source)
        time.sleep(0.05)
        ri.advance(111)  # R probe started 105 + timeout 6 == 111 boundary
        self.assertEqual(ri.status('R', 'late'), 'pending')
        self.assertNotIn(('R', 'late'), records)  # no row before delivery
        records_now = {(peer, eid) for peer, eid, *_ in ri.records()}
        self.assertNotIn(('R', 'late'), records_now)

        # The expired exchange freed the slot; R gets a fresh request from a
        # new return address.
        self.assertTrue(r.wait_requests(2))
        self.assertEqual(len(r.requests), 2)
        r_second_request, r_second_source = r.requests[1]
        self.assertNotEqual(r_second_source, r_first_source)

        # Answer the NEW request (started 111) with (705, 706); advance 112
        # yields the exact [102, 102] interval and exactly one R/late row.
        r.send(make_probe_reply(r_second_request, 705, 706),
               r_second_source)
        ri.advance(112)
        self.assertEqual(ri.status('R', 'late'), 'accepted')
        r_rows = [(eid, lo, hi) for peer, eid, _b, lo, hi in ri.records()
                  if peer == 'R']
        self.assertEqual(r_rows, [('late', 102, 102)])

        # --- Full delivery semantics: identities, original bytes, order. ---
        expected = (
            ('P', 'base', b'P-base', 96, 98),
            ('P', 'after_prepare', b'P-after-prepare', 101, 103),
            ('S', 'rollback', b'S-rollback', 95, 99),
            ('S', 'after_failure', b'S-after-failure', 97, 101),
            ('Q', 'queued', b'Q-queued', 99, 102),
            ('Q', 'joined', b'Q-joined', 102, 105),
            ('Q', 'before_switch', b'Q-before-switch', 103, 106),
            ('P', 'after_switch', b'P-after-switch', 104, 106),
            ('R', 'late', b'R-late', 102, 102),
        )
        self.assertEqual(ri.records(), expected)

        # Close reaps the active (second-generation) worker.
        ri.close()
        self.assertTrue(pid_reaped(pid2))
        self.assertTrue(pid_reaped(old_pid))
        self.assertTrue(pid_reaped(pid1))

        # An independent SQLite connection reads every committed result with
        # exact identity/bytes/interval and exactly one row per identity.
        with sqlite3.connect(db_path) as db:
            rows = tuple(db.execute(
                'SELECT peer, event_id, payload, earliest, latest '
                'FROM accepted ORDER BY rowid'))
            counts = dict(db.execute(
                'SELECT peer || "/" || event_id, COUNT(*) '
                'FROM accepted GROUP BY 1'))
        self.assertEqual(rows, expected)
        self.assertEqual(len(rows), 9)
        self.assertTrue(all(count == 1 for count in counts.values()))
        self.assertEqual(set(counts), {
            'P/base', 'P/after_prepare', 'P/after_switch',
            'S/rollback', 'S/after_failure',
            'Q/queued', 'Q/joined', 'Q/before_switch',
            'R/late'})

        # The rolling-produced library is an ordinary MultiPeerIntake DB:
        # CohortReader selects a shared tick across P/Q/R (cut 102, where
        # P/after_prepare [101,103], Q/joined [102,105] and R/late [102,102]
        # all cover the tick; S's merged hull stops at 101).
        reader = CohortReader(db_path)
        try:
            chosen = reader.select(['P', 'Q', 'R'], 0, BIG_DEADLINE)
            self.assertIsNotNone(chosen)
            cut, members = chosen
            self.assertEqual(cut, 102)
            self.assertEqual(
                [(peer, eid) for peer, eid, _length in members],
                [('P', 'after_prepare'), ('Q', 'joined'), ('R', 'late')])
        finally:
            reader.close()


class SharedQuotaAcrossSwitchTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.peer = PeerNode()
        self.addCleanup(self.peer.close)

    def test_sixty_three_probes_before_switch_only_last_one_after(self):
        db_path = Path(self._tmp.name) / 'quota.db'
        ri = RollingIntake(
            db_path, {'T': self.peer.addr}, bind_host='127.0.0.1',
            lifetime=60, max_age=25, probe_timeout=1)
        self.addCleanup(ri.close)

        # One perpetually pending reading; manual ticks outrun the 1-tick
        # timeout so every advance expires the previous probe and sends the
        # next one.  Advances at 0,2,...,124 emit probes #1..#63.
        self.assertEqual(
            ri.submit('T', 'long', 0, b'long-reading', BIG_DEADLINE, now=0),
            'pending')
        now = 0
        for _ in range(63):
            ri.advance(now)
            now += 2
        self.assertTrue(self.peer.wait_requests(63))
        self.assertEqual(len(self.peer.requests), 63)

        pid = ri.prepare_replacement()
        self.assertTrue(ri.promote(pid))
        self.assertEqual(ri.active_pid, pid)

        # The transferred request #63 (started 124, timeout 1) expires at 126;
        # the cumulative counter is 63, so the 64th and final probe goes out
        # from the NEW process.
        ri.advance(126)
        self.assertTrue(self.peer.wait_requests(64))
        self.assertEqual(len(self.peer.requests), 64)

        # Cap reached for the whole instance: no probe #65.
        ri.advance(128)
        wait_until(lambda: len(self.peer.requests) >= 65, timeout=0.3)
        self.assertEqual(len(self.peer.requests), 64)

        ri.close()
        self.assertTrue(pid_reaped(pid))


class RollingApiContractTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.peer = PeerNode()
        self.addCleanup(self.peer.close)
        self.db = Path(self._tmp.name) / 'api.db'

    def make_ri(self, **overrides):
        kwargs = dict(
            path=self.db, peers={'P': self.peer.addr},
            bind_host='127.0.0.1', lifetime=60, max_age=25,
            probe_timeout=6)
        kwargs.update(overrides)
        return RollingIntake(**kwargs)

    def test_constructor_validation_matches_multi_peer(self):
        with self.assertRaises(ValueError):
            RollingIntake(Path(self._tmp.name) / 'bad.db', {},
                          bind_host='127.0.0.1', lifetime=60,
                          max_age=25, probe_timeout=6)
        with self.assertRaises(ValueError):
            RollingIntake(self.db, {'P': self.peer.addr},
                          bind_host='not-an-ip', lifetime=60,
                          max_age=25, probe_timeout=6)
        with self.assertRaises(ValueError):
            RollingIntake(self.db, {'P': self.peer.addr},
                          bind_host='127.0.0.1', lifetime=10,
                          max_age=25, probe_timeout=6)

    def test_double_prepare_and_pid_validation(self):
        ri = self.make_ri()
        self.addCleanup(ri.close)
        active = ri.active_pid

        pid = ri.prepare_replacement()
        with self.assertRaises(RuntimeError):
            ri.prepare_replacement()
        with self.assertRaises(ValueError):
            ri.promote(active)          # the active PID is not a candidate
        with self.assertRaises(ValueError):
            ri.promote(123456789)
        with self.assertRaises(ValueError):
            ri.promote('not-a-pid')

        # Authorization rejects: False result, candidate reaped, retry works.
        self.assertFalse(ri.promote(pid, permit=lambda candidate_pid: False))
        self.assertTrue(pid_reaped(pid))

        pid2 = ri.prepare_replacement()
        self.assertNotEqual(pid2, pid)
        self.assertTrue(ri.promote(pid2))
        self.assertEqual(ri.active_pid, pid2)
        ri.close()
        self.assertTrue(pid_reaped(pid2))
        self.assertTrue(pid_reaped(active))
        with self.assertRaises(RuntimeError):
            ri.advance(1)

    def test_permit_exception_returns_false_and_retry_succeeds(self):
        ri = self.make_ri()
        self.addCleanup(ri.close)

        pid = ri.prepare_replacement()

        def raising_permit(_pid):
            raise RuntimeError('final authorization failed')

        self.assertFalse(ri.promote(pid, permit=raising_permit))
        self.assertTrue(pid_reaped(pid))
        self.assertEqual(ri.active_pid, ri._active_pid)  # still the original

        pid2 = ri.prepare_replacement()
        self.assertTrue(ri.promote(pid2, permit=lambda _pid: True))
        self.assertEqual(ri.active_pid, pid2)

    def test_permit_hook_that_waipids_candidate_still_yields_false_and_retry(self):
        """A harness that reaps the killed candidate itself must not break promote."""
        ri = self.make_ri()
        self.addCleanup(ri.close)
        active = ri.active_pid
        pid = ri.prepare_replacement()

        def kill_and_reap(pid_value):
            os.kill(pid_value, signal.SIGKILL)
            _reaped, _status = os.waitpid(pid_value, 0)  # harness reaps it
            return True

        self.assertFalse(ri.promote(pid, permit=kill_and_reap))
        self.assertEqual(ri.active_pid, active)
        # The slot is clear and a fresh candidate can take over.
        pid2 = ri.prepare_replacement()
        self.assertTrue(ri.promote(pid2))
        self.assertEqual(ri.active_pid, pid2)

    def test_close_with_pending_candidate_reaps_everything_and_is_idempotent(self):
        ri = self.make_ri()
        active = ri.active_pid
        pid = ri.prepare_replacement()
        ri.close()
        ri.close()  # idempotent
        self.assertTrue(pid_reaped(pid))
        self.assertTrue(pid_reaped(active))

    def test_worker_exceptions_propagate_with_their_type(self):
        ri = self.make_ri()
        self.addCleanup(ri.close)
        with self.assertRaises(ValueError):
            ri.submit('NOPE', 'e', 1, b'x', BIG_DEADLINE, now=0)
        with self.assertRaises(KeyError):
            ri.status('P', 'missing')
        ri.submit('P', 'clock', 1, b'x', BIG_DEADLINE, now=10)
        with self.assertRaises(ValueError):
            ri.advance(9)  # local ticks must not move backwards

    def test_candidate_startup_failure_is_oserror_and_active_continues(self):
        class FailingIntake:
            def __init__(self, **_kwargs):
                raise OSError('simulated candidate bootstrap failure')

        ri = self.make_ri()
        self.addCleanup(ri.close)
        active = ri.active_pid

        with mock.patch.object(rolling_intake, 'MultiPeerIntake', FailingIntake):
            with self.assertRaises(OSError):
                ri.prepare_replacement()
        self.assertEqual(ri.active_pid, active)

        # The original worker still serves and a real candidate can be prepared.
        self.assertEqual(
            ri.submit('P', 'still-here', 1, b'x', BIG_DEADLINE, now=0),
            'pending')
        pid = ri.prepare_replacement()
        self.assertTrue(ri.promote(pid))
        self.assertEqual(ri.active_pid, pid)


if __name__ == '__main__':
    unittest.main(verbosity=2)
