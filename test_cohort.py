"""Acceptance tests for CohortReader and purge_before.

Committed rows are produced through the public ``MultiPeerIntake.submit`` API.
Each peer's calibration is seeded with one exact sample of width ``W`` so that
a remote tick ``t`` maps to the closed local interval ``[t, t + W]``.  That lets
the tests state the task's intervals directly instead of relying on wall-clock
timing, while admission still runs every original ``_evaluate`` check.
"""
import hashlib
import os
import sqlite3
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import (
    MAX_PULL_BYTES,
    Calibration,
    CohortReader,
    MultiPeerIntake,
    Sample,
    purge_before,
)


WIDTH = 5


def seed_calibration(intake, peer, width=WIDTH):
    """Replace one peer's calibration with a sample giving offsets [-width, 0].

    Sample(0, 0, 0, width) has ``low = -width`` and ``high = 0``, so
    ``local_window(t, now) == (t, t + width)`` for every ``now``.
    """
    calibration = Calibration(10 ** 9)
    calibration.observe(Sample(0, 0, 0, width))
    intake._calibrations[peer] = calibration


def build_intake(path, peers, width=WIDTH):
    addresses = {name: ('127.0.0.1', 10000 + index)
                 for index, name in enumerate(peers)}
    intake = MultiPeerIntake(
        path, addresses, bind_host='127.0.0.1',
        lifetime=10 ** 9, max_age=20, probe_timeout=1000)
    for peer in peers:
        seed_calibration(intake, peer, width)
    return intake


def ingest(intake, peer, event_id, earliest, payload, now, width=WIDTH):
    status = intake.submit(
        peer, event_id, earliest, payload, 10 ** 12, now)
    assert status == 'accepted', (peer, event_id, status)
    return status


def drain(reader, limit=MAX_PULL_BYTES):
    """Pull/ack everything, returning ``[((peer, event_id), bytes), ...]``."""
    blocks = []
    while True:
        block = reader.pull(limit)
        if block is None:
            return blocks
        peer, event_id, offset, data = block
        reader.ack(len(data))
        if blocks and blocks[-1][0] == (peer, event_id):
            blocks[-1] = (blocks[-1][0], blocks[-1][1] + data)
        else:
            blocks.append(((peer, event_id), data))


class CohortSelectionTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / 'cohort.db'
        self.intake = build_intake(self.path, ['P', 'Q', 'R'])
        self.addCleanup(self.intake.close)
        # The task's opening rows: P/e0=[92,97], Q/e0=[98,103].
        ingest(self.intake, 'P', 'e0', 92, b'P-e0', 100)
        ingest(self.intake, 'Q', 'e0', 98, b'Q-e0', 103)

    def test_no_common_tick_then_retry_on_same_reader(self):
        reader = CohortReader(self.path)
        self.addCleanup(reader.close)
        self.assertIsNone(reader.select(['P', 'Q'], 90, 120))
        # A missing cohort has no delivery side effects; rows stay readable.
        self.assertEqual(
            [(peer, event_id) for peer, event_id, *_ in self.intake.records()],
            [('P', 'e0'), ('Q', 'e0')])
        self.assertEqual(reader.pull(1) if False else None, None)
        with self.assertRaises(RuntimeError):
            reader.pull(1)  # still unselected, so pull is illegal

        ingest(self.intake, 'P', 'e1', 98, b'P-e1-bytes', 103)
        self.assertEqual(reader.select(['P', 'Q'], 90, 120),
                         (98, (('P', 'e1', 10), ('Q', 'e0', 4))))
        self.assertEqual(drain(reader), [
            (('P', 'e1'), b'P-e1-bytes'),
            (('Q', 'e0'), b'Q-e0'),
        ])
        self.assertIsNone(reader.pull(1))

    def test_smallest_common_tick_and_event_id_string_order(self):
        # Several rows overlap the cut; reverse insertion order and non-ASCII
        # ids prove selection uses Python string order, not rowid order.
        ingest(self.intake, 'P', 'e1', 98, b'P-e1', 103)
        for event_id, payload in [('é', b'non-ascii'), ('b', b'lower'),
                                  ('B', b'upper'), ('a', b'a')]:
            ingest(self.intake, 'R', event_id, 98, payload, 103)
        reader = CohortReader(self.path)
        self.addCleanup(reader.close)
        self.assertEqual(
            reader.select(['R', 'P', 'Q'], 0, 10 ** 12),
            (98, (('R', 'B', 5), ('P', 'e1', 4), ('Q', 'e0', 4))))
        self.assertEqual(drain(reader), [
            (('R', 'B'), b'upper'), (('P', 'e1'), b'P-e1'),
            (('Q', 'e0'), b'Q-e0')])

    def test_gap_between_a_peers_rows_is_not_covered_by_its_hull(self):
        gap = Path(self._tmp.name) / 'gap.db'
        intake = build_intake(gap, ['A', 'B'])
        self.addCleanup(intake.close)
        ingest(intake, 'A', 'e1', 1, b'a1', 10)
        ingest(intake, 'B', 'e1', 7, b'b1', 15)
        ingest(intake, 'A', 'e2', 10, b'a2', 20)
        # A covers [1,6] ∪ [10,15]; B covers [7,12].  Their hulls overlap at 7,
        # but their real coverage is only [10,12], so the cut must be 10.
        reader = CohortReader(gap)
        self.addCleanup(reader.close)
        self.assertEqual(reader.select(['A', 'B'], 0, 20),
                         (10, (('A', 'e2', 2), ('B', 'e1', 2))))

    def test_window_start_and_end_bound_the_cut(self):
        ingest(self.intake, 'P', 'e1', 98, b'P-e1', 103)
        reader = CohortReader(self.path)
        self.addCleanup(reader.close)
        # Coverage is P: [92,97] ∪ [98,103], Q: [98,103].
        self.assertIsNone(reader.select(['P', 'Q'], 104, 120))
        self.assertIsNone(reader.select(['P', 'Q'], 90, 97))
        self.assertEqual(reader.select(['P', 'Q'], 99, 102),
                         (99, (('P', 'e1', 4), ('Q', 'e0', 4))))

    def test_select_validation_and_single_selection(self):
        reader = CohortReader(self.path)
        self.addCleanup(reader.close)
        for peers in [[], ['P'] * 2, [f'P{i}' for i in range(17)], 'P',
                      [''], ['P', 3]]:
            with self.assertRaises(ValueError):
                reader.select(peers, 0, 10)
        with self.assertRaises(ValueError):
            reader.select(['P'], -1, 10)
        with self.assertRaises(ValueError):
            reader.select(['P'], 0, 10 ** 12 + 1)
        with self.assertRaises(ValueError):
            reader.select(['P'], 10, 9)
        with self.assertRaises(RuntimeError):
            reader.pull(1)  # no selection yet
        self.assertEqual(reader.select(['P'], 0, 10 ** 12),
                         (92, (('P', 'e0', 4),)))
        with self.assertRaises(RuntimeError):
            reader.select(['P'], 0, 10 ** 12)
        reader.close()
        reader.close()  # idempotent
        for call in [lambda: reader.select(['P'], 0, 1),
                     lambda: reader.pull(1), lambda: reader.ack(0)]:
            with self.assertRaises(RuntimeError):
                call()


class CohortDeliveryTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / 'delivery.db'
        self.intake = build_intake(self.path, ['P', 'Q'])
        self.addCleanup(self.intake.close)
        ingest(self.intake, 'P', 'e1', 98, b'P-e1-payload', 103)
        ingest(self.intake, 'Q', 'e0', 98, b'Q-e0-payload', 103)

    def test_short_ack_resumes_without_skip_or_duplicate(self):
        reader = CohortReader(self.path)
        self.addCleanup(reader.close)
        self.assertEqual(reader.select(['P', 'Q'], 0, 200),
                         (98, (('P', 'e1', 12), ('Q', 'e0', 12))))
        self.assertEqual(reader.pull(4), ('P', 'e1', 0, b'P-e1'))
        # Re-pulling without an ack reads from the same unacknowledged offset.
        self.assertEqual(reader.pull(2), ('P', 'e1', 0, b'P-'))
        reader.ack(2)  # acknowledges the *most recently returned* block
        self.assertEqual(reader.pull(4), ('P', 'e1', 2, b'e1-p'))
        # Without an ack, repeating the pull is legal and reads the same block.
        self.assertEqual(reader.pull(100), ('P', 'e1', 2, b'e1-payload'))
        reader.ack(0)  # a zero-length ack still consumes the opportunity
        with self.assertRaises(RuntimeError):
            reader.ack(1)  # no block is awaiting acknowledgement now
        self.assertEqual(reader.pull(4), ('P', 'e1', 2, b'e1-p'))
        reader.ack(4)
        self.assertEqual(reader.pull(100), ('P', 'e1', 6, b'ayload'))
        reader.ack(2)
        self.assertEqual(reader.pull(100), ('P', 'e1', 8, b'load'))
        reader.ack(4)
        self.assertEqual(reader.pull(100), ('Q', 'e0', 0, b'Q-e0-payload'))
        reader.ack(12)
        self.assertIsNone(reader.pull(100))
        self.assertIsNone(reader.pull(100))

    def test_zero_length_members_are_selected_but_skipped(self):
        empty = Path(self._tmp.name) / 'empty.db'
        intake = build_intake(empty, ['A', 'B', 'C'])
        self.addCleanup(intake.close)
        ingest(intake, 'A', 'zero', 50, b'', 60)
        ingest(intake, 'B', 'data', 50, b'bb', 60)
        ingest(intake, 'C', 'zero', 50, b'', 60)
        reader = CohortReader(empty)
        self.addCleanup(reader.close)
        self.assertEqual(reader.select(['A', 'B', 'C'], 0, 100),
                         (50, (('A', 'zero', 0), ('B', 'data', 2),
                               ('C', 'zero', 0))))
        self.assertEqual(reader.pull(10), ('B', 'data', 0, b'bb'))
        reader.ack(2)
        self.assertIsNone(reader.pull(10))

    def test_limits_and_error_paths_do_not_advance(self):
        reader = CohortReader(self.path)
        self.addCleanup(reader.close)
        reader.select(['P'], 0, 200)
        for limit in [0, -1, MAX_PULL_BYTES + 1, True, 1.5]:
            with self.assertRaises(ValueError):
                reader.pull(limit)
        self.assertEqual(reader.pull(2), ('P', 'e1', 0, b'P-'))
        for n in [-1, 3, True, 1.5]:
            with self.assertRaises(ValueError):
                reader.ack(n)
        # Invalid acknowledgements leave the block pending and the offset fixed.
        reader.ack(1)
        self.assertEqual(reader.pull(2), ('P', 'e1', 1, b'-e'))

    def test_failed_read_does_not_advance_or_replace_pending(self):
        reader = CohortReader(self.path)
        self.addCleanup(reader.close)
        reader.select(['P'], 0, 200)
        self.assertEqual(reader.pull(2), ('P', 'e1', 0, b'P-'))
        original_read = reader._spool.read

        def broken(offset, length):
            raise OSError('disk gone')

        reader._spool.read = broken
        with self.assertRaises(OSError):
            reader.pull(2)
        reader._spool.read = original_read
        # The pending block is unchanged; the failed pull advanced nothing.
        reader.ack(1)
        self.assertEqual(reader.pull(2), ('P', 'e1', 1, b'-e'))

    def test_two_readers_are_independent(self):
        first = CohortReader(self.path)
        second = CohortReader(self.path)
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        first.select(['P', 'Q'], 0, 200)
        second.select(['P', 'Q'], 0, 200)
        self.assertEqual(first.pull(2), ('P', 'e1', 0, b'P-'))
        first.ack(2)
        self.assertEqual(second.pull(2), ('P', 'e1', 0, b'P-'))
        second.ack(2)
        self.assertEqual(first.pull(2), ('P', 'e1', 2, b'e1'))
        first.ack(2)
        self.assertEqual(second.pull(2), ('P', 'e1', 2, b'e1'))
        second.ack(2)


class PurgeTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / 'purge.db'
        self.intake = build_intake(self.path, ['P', 'Q', 'R'])
        self.addCleanup(self.intake.close)
        ingest(self.intake, 'P', 'e0', 92, b'P-e0', 100)
        ingest(self.intake, 'Q', 'e0', 98, b'Q-e0', 103)
        ingest(self.intake, 'P', 'e1', 98, b'P-e1-payload', 103)
        ingest(self.intake, 'R', 'keep', 99, b'R-keep', 104)

    def test_purge_boundary_counts_and_visibility(self):
        self.assertEqual(purge_before(self.path, 104), 3)
        self.assertEqual(self.intake.records(),
                         (('R', 'keep', b'R-keep', 99, 104),))
        self.assertEqual(purge_before(self.path, 104), 0)
        self.assertEqual(purge_before(self.path, 105), 1)
        with sqlite3.connect(self.path) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM accepted').fetchone(), (0,))

    def test_purge_while_paused_then_collector_continues(self):
        original = CohortReader(self.path)
        self.addCleanup(original.close)
        self.assertEqual(original.select(['P', 'Q'], 90, 120),
                         (98, (('P', 'e1', 12), ('Q', 'e0', 4))))
        # Confirm only the first two bytes of P/e1, then pause.
        self.assertEqual(original.pull(4), ('P', 'e1', 0, b'P-e1'))
        original.ack(2)

        # An independent connection purges while the reader is paused with an
        # unacknowledged block.  R/keep has latest == 104 and must survive.
        self.assertEqual(purge_before(self.path, 104), 3)
        self.assertEqual(self.intake.records(),
                         (('R', 'keep', b'R-keep', 99, 104),))

        # The collector keeps accepting new rows after the purge.
        ingest(self.intake, 'P', 'e2', 110, b'P-e2', 115)
        ingest(self.intake, 'Q', 'e2', 109, b'Q-e2', 115)
        self.assertEqual(
            self.intake.records(),
            (('R', 'keep', b'R-keep', 99, 104),
             ('P', 'e2', b'P-e2', 110, 115),
             ('Q', 'e2', b'Q-e2', 109, 114)))

        # A fresh reader sees only surviving rows plus the new writes and picks
        # the earliest tick covered by both P/e2 and Q/e2: 110.
        fresh = CohortReader(self.path)
        self.addCleanup(fresh.close)
        self.assertEqual(fresh.select(['P', 'Q'], 90, 120),
                         (110, (('P', 'e2', 4), ('Q', 'e2', 4))))
        self.assertEqual(drain(fresh), [
            (('P', 'e2'), b'P-e2'), (('Q', 'e2'), b'Q-e2')])

        # The original reader resumes at offset 2 and still delivers the exact
        # original bytes of Q/e0 even though every one of its rows was purged.
        self.assertEqual(original.pull(100),
                         ('P', 'e1', 2, b'e1-payload'))
        original.ack(10)
        self.assertEqual(original.pull(100), ('Q', 'e0', 0, b'Q-e0'))
        original.ack(4)
        self.assertIsNone(original.pull(100))

    def test_purge_validation(self):
        with self.assertRaises(ValueError):
            purge_before(self.path, -1)
        with self.assertRaises(ValueError):
            purge_before(self.path, True)
        with self.assertRaises(ValueError):
            purge_before(self.path, 10 ** 12 + 1)


class HeapBudgetTests(unittest.TestCase):
    def test_sixteen_full_payloads_stay_under_budget(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'budget.db'
            peers = [f'P{i:02d}' for i in range(16)]
            payloads = {name: bytes([65 + index]) * (64 * 1024)
                        for index, name in enumerate(peers)}
            digests = {name: hashlib.sha256(data).hexdigest()
                       for name, data in payloads.items()}
            intake = build_intake(path, peers)
            try:
                for name in peers:
                    ingest(intake, name, 'reading', 100, payloads[name], 110)
            finally:
                intake.close()

            peer_order = list(reversed(peers))  # delivery follows caller order
            tracemalloc.start()
            try:
                baseline = tracemalloc.get_traced_memory()[0]
                reader = CohortReader(path)
                result = reader.select(peer_order, 0, 200)
                self.assertIsNotNone(result)
                cut, members = result
                self.assertEqual(cut, 100)
                self.assertEqual([member[0] for member in members], peer_order)
                self.assertTrue(
                    all(member[2] == 64 * 1024 for member in members))
                # Private staging is on disk and no larger than the cohort.
                self.assertIsNotNone(reader._spool._file)
                self.assertEqual(
                    os.fstat(reader._spool._file.fileno()).st_size,
                    len(peers) * 64 * 1024)

                seen = {}
                total = 0
                largest_block = 0
                for name, event_id, length in members:
                    digest = hashlib.sha256()
                    received = 0
                    while received < length:
                        peer, got_event, offset, data = reader.pull(16384)
                        self.assertEqual(peer, name)
                        self.assertEqual(got_event, event_id)
                        self.assertEqual(offset, received)
                        largest_block = max(largest_block, len(data))
                        total += len(data)
                        received += len(data)
                        digest.update(data)
                        reader.ack(len(data))
                    seen[name] = digest.hexdigest()

                self.assertIsNone(reader.pull(16384))
                self.assertEqual(total, 16 * 64 * 1024)
                self.assertLessEqual(largest_block, 16384)
                for name in peers:
                    self.assertEqual(seen[name], digests[name])
                reader.close()
                self.assertIsNone(reader._spool)  # staging released on close
                peak = tracemalloc.get_traced_memory()[1]
            finally:
                tracemalloc.stop()
            self.assertLessEqual(peak - baseline, 640 * 1024)


if __name__ == '__main__':
    unittest.main(verbosity=2)
