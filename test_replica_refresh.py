"""Acceptance tests for the resumable SQLite mirror refresh.

The main test reproduces the caller acceptance scenario from the task brief:

* a first refresh delivers ``P/a``, ``P/m``, ``P/z`` as the activated previous
  version;
* the next round pre-pulls ``P/a`` with ``limit=1``; the target commits but the
  source ack is lost, so both ends are closed and reopened and the exact page
  is re-delivered; tampered/skipped/wrong-id pages are rejected while
  ``read_replica`` still shows the previous version;
* the old ``P/a`` and ``P/m`` are purged (first cleanup count), a fresh
  ``MultiPeerIntake`` instance re-admits a differently sized/intervaled
  ``P/a`` and a ``P/0`` sorting before the scanned key, and an independent
  connection checkpoints the source directory;
* prefetch exhausts and freezes the view ``{P/0, new P/a, P/z}``; a second
  cleanup removes the new ``P/a`` and ``P/z`` and ``P/post`` is written after
  the freeze; the fence survives source changes and a source rebuild;
* correction pages carry ``P/0`` and the new ``P/a`` while the already
  prefetched unchanged ``P/z`` is never resent; the final page is received
  only after the source directory is moved away and switches the independent
  read to the exact frozen rows;
* the final receipt is then simulated lost again: reopen both ends, re-pull the
  identical final page, re-receive idempotently and complete the ack; the
  activated version is unchanged.

A second test measures the source-directory growth boundary with 24 full
64 KiB rows and ``limit=1`` at the paused, pre-acknowledgement checkpoint.
"""
import os
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import (
    Calibration,
    MultiPeerIntake,
    Sample,
    purge_before,
)
from replica_refresh import (
    ReplicaSource,
    ReplicaTarget,
    read_replica,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def enable_wal(path):
    con = sqlite3.connect(str(path))
    try:
        mode = con.execute('PRAGMA journal_mode=WAL').fetchone()[0]
        assert mode == 'wal', mode
    finally:
        con.close()


def build_intake(path, peers=('P',)):
    """Real MultiPeerIntake with a zero-width calibration: remote t -> [t, t]."""
    intake = MultiPeerIntake(
        path,
        {name: ('127.0.0.1', 33000 + index)
         for index, name in enumerate(peers)},
        bind_host='127.0.0.1',
        lifetime=10 ** 9, max_age=20, probe_timeout=1000)
    for peer in peers:
        calibration = Calibration(10 ** 9)
        calibration.observe(Sample(0, 0, 0, 0))
        intake._calibrations[peer] = calibration
    return intake


def ingest_point(intake, peer, event_id, tick, payload):
    status = intake.submit(
        peer, event_id, tick, payload, 10 ** 12, tick)
    assert status == 'accepted', (peer, event_id, status)


def seed_rows(path, rows, peer='P'):
    """Create a WAL MultiPeerIntake library and admit ``(eid, tick, payload)``.

    Ticks must be non-decreasing in submission order; callers order ``rows``
    accordingly when clock values matter.
    """
    enable_wal(path)
    intake = build_intake(path, (peer,))
    try:
        for event_id, tick, payload in rows:
            ingest_point(intake, peer, event_id, tick, payload)
    finally:
        intake.close()


def directory_size(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def checkpoint_truncate(path):
    con = sqlite3.connect(str(path))
    try:
        result = con.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
        return result[0]
    finally:
        con.close()


def drive_refresh(source, target, limit=1):
    """Deliver one whole refresh with normal acks; return all pages.

    The driver performs the protocol's freeze step exactly once when the
    prefetch scan first returns ``None``, then delivers and acknowledges the
    correction/final pages.  It is not used for crash-recovery scenarios.
    """
    pages = []
    frozen = False
    while True:
        page = source.pull(limit)
        if page is None:
            if not frozen:
                source.freeze()
                frozen = True
                continue
            return pages
        received = target.receive(page)
        assert received == page[1], (received, page[1])
        pages.append(page)
        source.ack(page[1])
        if page[3] is not None:
            # Final page acknowledged: pull is now exhausted.
            assert source.pull(limit) is None
            return pages


def source_table(path):
    con = sqlite3.connect(str(path))
    try:
        rows = tuple(con.execute(
            'SELECT peer, event_id, payload, earliest, latest '
            'FROM accepted').fetchall())
    finally:
        con.close()
    # Report in the contract's Python (peer, event_id) order.
    return tuple(sorted(rows, key=lambda row: (row[0], row[1])))


# ---------------------------------------------------------------------------
# Argument and read-entry contracts
# ---------------------------------------------------------------------------

class EntryContractTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.src = self.root / 'src.db'
        self.tgt = self.root / 'tgt.db'
        seed_rows(self.src, [('a', 10, b'a'), ('m', 20, b'm'),
                             ('z', 30, b'z')])

    def test_refresh_id_and_limit_validation(self):
        with self.assertRaises(ValueError):
            ReplicaSource(self.src, '')
        with self.assertRaises(ValueError):
            ReplicaSource(self.src, 'x' * 65)
        with self.assertRaises(ValueError):
            ReplicaSource(self.src, 123)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            ReplicaTarget(self.tgt, '')
        with self.assertRaises(ValueError):
            ReplicaTarget(self.tgt, 'x' * 65)

        source = ReplicaSource(self.src, 'validate')
        self.addCleanup(source.close)
        for bad in (0, 17, -1, True, False, 1.0, '1', None):
            with self.assertRaises(ValueError):
                source.pull(bad)  # type: ignore[arg-type]
        # Valid boundaries produce pages.
        page1 = source.pull(1)
        self.assertEqual(page1[1], 1)
        source.ack(1)
        page16 = source.pull(16)
        self.assertLessEqual(len(page16[2]), 16)
        source.ack(page16[1])

    def test_read_replica_none_without_activation(self):
        self.assertIsNone(read_replica(self.root / 'missing.db'))
        target = ReplicaTarget(self.tgt, 'fresh')
        self.addCleanup(target.close)
        self.assertIsNone(read_replica(self.tgt))
        target.receive(('fresh', 1,
                        (('put', 'P', 'a', b'a', 10, 10),), None))
        # A normal page builds staging but does not activate.
        self.assertIsNone(read_replica(self.tgt))
        target.receive(('fresh', 2, (), 'fence-only'))
        snap = read_replica(self.tgt)
        self.assertEqual(snap[0], 'fresh')
        self.assertEqual(snap[1], 'fence-only')
        self.assertEqual(snap[2], (('P', 'a', b'a', 10, 10),))

    def test_read_replica_on_non_replica_file_returns_none(self):
        weird = self.root / 'plain.txt'
        weird.write_text('not a sqlite database')
        self.assertIsNone(read_replica(weird))

    def test_first_pull_uses_python_key_order_not_insertion(self):
        # Insertion/tick order is z, m, a; Python key order is a, m, z.
        path = self.root / 'order.db'
        seed_rows(path, [('z', 10, b'z-payload'),
                         ('m', 20, b'm-payload'),
                         ('a', 30, b'a-payload')])
        source = ReplicaSource(path, 'order-rid')
        self.addCleanup(source.close)
        page = source.pull(1)
        self.assertEqual(page, (
            'order-rid', 1,
            (('put', 'P', 'a', b'a-payload', 30, 30),), None))


# ---------------------------------------------------------------------------
# Source protocol and reconciliation semantics
# ---------------------------------------------------------------------------

class SourceProtocolTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.src = self.root / 'src.db'
        self.tgt = self.root / 'tgt.db'

    def _seed(self, rows):
        seed_rows(self.src, rows)

    def test_full_limit16_stream_and_exact_read_rows(self):
        self._seed([('a', 100, b'a-payload'),
                    ('m', 100, b'm-payload'),
                    ('z', 200, b'z-payload'),
                    ('0', 250, b'zero')])
        source = ReplicaSource(self.src, 'full')
        target = ReplicaTarget(self.tgt, 'full')
        self.addCleanup(source.close)
        self.addCleanup(target.close)

        pages = drive_refresh(source, target, limit=16)
        # One normal page with all four rows, then the final page.
        self.assertEqual([p[1] for p in pages], [1, 2])
        self.assertIsNone(pages[0][3])
        self.assertEqual(len(pages[0][2]), 4)
        self.assertEqual([c[2] for c in pages[0][2]],
                         ['0', 'a', 'm', 'z'])
        final = pages[1]
        self.assertEqual(final[2], ())
        self.assertIsNotNone(final[3])
        self.assertGreaterEqual(len(final[3]), 1)
        self.assertLessEqual(len(final[3]), 64)
        self.assertEqual(final[3], source.freeze())

        snap = read_replica(self.tgt)
        self.assertEqual(snap[0], 'full')
        self.assertEqual(snap[1], final[3])
        self.assertEqual(snap[2], (
            ('P', '0', b'zero', 250, 250),
            ('P', 'a', b'a-payload', 100, 100),
            ('P', 'm', b'm-payload', 100, 100),
            ('P', 'z', b'z-payload', 200, 200),
        ))

    def test_unchanged_prefetched_rows_are_never_resent(self):
        self._seed([(f'e{i}', 10 + i, bytes([i]) * 8) for i in range(5)])
        source = ReplicaSource(self.src, 'once')
        target = ReplicaTarget(self.tgt, 'once')
        self.addCleanup(source.close)
        self.addCleanup(target.close)

        pages = drive_refresh(source, target, limit=2)
        normal = [p for p in pages if p[2]]
        final = [p for p in pages if not p[2]]
        self.assertEqual(len(final), 1)
        self.assertEqual([len(p[2]) for p in normal], [2, 2, 1])
        delivered_keys = [
            (change[1], change[2]) for page in normal for change in page[2]]
        self.assertEqual(sorted(delivered_keys),
                         sorted(( 'P', f'e{i}') for i in range(5)))
        self.assertEqual(len(delivered_keys), 5)  # each exactly once
        # No correction pages at all: freeze plan is empty.
        self.assertEqual(pages[-1][1], len(pages))
        snap = read_replica(self.tgt)
        self.assertEqual(len(snap[2]), 5)

    def test_prefetched_then_purged_key_becomes_delete_correction(self):
        self._seed([('a', 10, b'A-payload'), ('b', 20, b'B-payload')])
        source = ReplicaSource(self.src, 'purge-prefetched')
        target = ReplicaTarget(self.tgt, 'purge-prefetched')
        self.addCleanup(source.close)
        self.addCleanup(target.close)

        page1 = source.pull(2)
        self.assertEqual([c[2] for c in page1[2]], ['a', 'b'])
        self.assertEqual(target.receive(page1), 1)
        source.ack(1)

        self.assertEqual(purge_before(self.src, 100), 2)
        self.assertEqual(source.pull(2), None)  # prefetch exhausted
        fence = source.freeze()

        correction = source.pull(2)
        self.assertEqual(correction[1], 2)
        self.assertEqual(correction[2], (
            ('delete', 'P', 'a'), ('delete', 'P', 'b')))
        self.assertIsNone(correction[3])
        self.assertEqual(target.receive(correction), 2)
        source.ack(2)

        final = source.pull(2)
        self.assertEqual(final[2], ())
        self.assertEqual(final[3], fence)
        self.assertEqual(target.receive(final), 3)
        source.ack(3)
        self.assertIsNone(source.pull(2))

        self.assertEqual(read_replica(self.tgt),
                         ('purge-prefetched', fence, ()))

    def test_new_key_before_scan_cursor_becomes_put_correction(self):
        self._seed([('a', 100, b'old-a')])
        source = ReplicaSource(self.src, 'before-cursor')
        target = ReplicaTarget(self.tgt, 'before-cursor')
        self.addCleanup(source.close)
        self.addCleanup(target.close)

        page1 = source.pull(1)
        self.assertEqual(page1[2][0][3], b'old-a')
        target.receive(page1)
        source.ack(1)

        # New key sorts before the already scanned ('P', 'a') cursor.
        intake = build_intake(self.src)
        try:
            ingest_point(intake, 'P', '0', 900, b'zero-first')
        finally:
            intake.close()

        self.assertIsNone(source.pull(1))  # nothing after cursor
        fence = source.freeze()

        correction = source.pull(1)
        self.assertEqual(correction[2], (
            ('put', 'P', '0', b'zero-first', 900, 900),))
        target.receive(correction)
        source.ack(correction[1])

        final = source.pull(1)
        target.receive(final)
        source.ack(final[1])

        self.assertEqual(read_replica(self.tgt)[2], (
            ('P', '0', b'zero-first', 900, 900),
            ('P', 'a', b'old-a', 100, 100),
        ))

    def test_re_admitted_same_key_with_new_bytes_uses_frozen_bytes(self):
        self._seed([('a', 100, b'old-a')])
        source = ReplicaSource(self.src, 'readmit')
        target = ReplicaTarget(self.tgt, 'readmit')
        self.addCleanup(source.close)
        self.addCleanup(target.close)

        page1 = source.pull(1)
        target.receive(page1)
        source.ack(1)

        self.assertEqual(purge_before(self.src, 101), 1)
        intake = build_intake(self.src)
        try:
            ingest_point(intake, 'P', 'a', 300, b'new-a-bytes')
        finally:
            intake.close()

        self.assertIsNone(source.pull(1))
        fence = source.freeze()

        correction = source.pull(1)
        self.assertEqual(correction[2], (
            ('put', 'P', 'a', b'new-a-bytes', 300, 300),))
        target.receive(correction)
        source.ack(correction[1])
        final = source.pull(1)
        target.receive(final)
        source.ack(final[1])

        snap = read_replica(self.tgt)
        self.assertEqual(snap[1], fence)
        self.assertEqual(snap[2], (
            ('P', 'a', b'new-a-bytes', 300, 300),))

    def test_unacked_page_repull_exact_across_reopen_and_limit_rule(self):
        self._seed([('a', 10, b'a'), ('m', 20, b'm')])
        source = ReplicaSource(self.src, 'resume-src')
        target = ReplicaTarget(self.tgt, 'resume-src')
        self.addCleanup(target.close)

        page1 = source.pull(1)
        self.assertEqual(page1[1], 1)
        # Wrong page numbers (including non-integer markers) never advance the
        # one-page window: the same page stays pending and re-pulls identically.
        source.ack(2)
        source.ack(0)
        source.ack('1')  # type: ignore[arg-type]
        self.assertEqual(source.pull(1), page1)
        # Different limit on the unacked page is rejected.
        with self.assertRaises(ValueError):
            source.pull(2)
        self.assertEqual(source.pull(1), page1)

        source.ack(1)
        source.ack(1)  # duplicate confirmation of the last confirmed: no-op
        page2 = source.pull(1)
        self.assertEqual(page2[1], 2)
        # While page 2 is pending, acking the older confirmed page 1 is a
        # no-op and page 2 remains the re-pullable pending page.
        source.ack(1)
        self.assertEqual(source.pull(1), page2)
        source.close()

        # Rebuild the source object: the pending page is still exactly page2.
        reopened = ReplicaSource(self.src, 'resume-src')
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.pull(1), page2)
        with self.assertRaises(ValueError):
            reopened.pull(16)
        reopened.ack(2)
        self.assertIsNone(reopened.pull(1))  # prefetch exhausted
        fence = reopened.freeze()

        final = reopened.pull(1)
        self.assertEqual(final[3], fence)
        # Target never received anything in this test except via manual path;
        # drive the final page through the target to complete activation.
        target.receive(page1)
        target.receive(page2)
        target.receive(final)
        reopened.ack(final[1])
        self.assertEqual(read_replica(self.tgt)[1], fence)
        source.close()

    def test_freeze_gate_and_stable_fence_after_rebuild_and_changes(self):
        self._seed([('a', 10, b'a'), ('m', 20, b'm')])
        source = ReplicaSource(self.src, 'fence-stable')
        self.addCleanup(source.close)

        page1 = source.pull(1)
        with self.assertRaises(RuntimeError):
            source.freeze()  # page1 still unacked: prefetch not exhausted
        source.ack(1)
        page2 = source.pull(1)
        with self.assertRaises(RuntimeError):
            source.freeze()  # page2 pending
        source.ack(2)
        self.assertIsNone(source.pull(1))  # exhausted
        fence = source.freeze()
        self.assertEqual(fence, source.freeze())

        # Source changes after the freeze must not move the fence.
        self.assertEqual(purge_before(self.src, 100), 2)
        source.close()
        rebuilt = ReplicaSource(self.src, 'fence-stable')
        self.addCleanup(rebuilt.close)
        self.assertEqual(rebuilt.freeze(), fence)
        # The frozen snapshot matched every prefetched fingerprint, so the
        # post-freeze purge cannot add corrections: the next page is the final
        # page carrying the original fence (the purge happened after the
        # delivery point and must not change this refresh's stream).
        final = rebuilt.pull(16)
        self.assertEqual(final[1], 3)
        self.assertEqual(final[2], ())
        self.assertEqual(final[3], fence)
        rebuilt.ack(3)
        self.assertIsNone(rebuilt.pull(16))

    def test_one_active_refresh_per_source_database(self):
        self._seed([('a', 10, b'a')])
        source = ReplicaSource(self.src, 'first')
        self.addCleanup(source.close)
        source.pull(1)  # mid-refresh

        with self.assertRaises(RuntimeError):
            ReplicaSource(self.src, 'second')

        # Finish the first refresh, then a new id is accepted.
        source.ack(1)
        self.assertIsNone(source.pull(1))
        source.freeze()
        final = source.pull(1)
        source.ack(final[1])
        source.close()

        following = ReplicaSource(self.src, 'second')
        self.addCleanup(following.close)
        self.assertIsNotNone(following.pull(1))  # rows still present

    def test_close_is_idempotent_and_closed_object_rejects_calls(self):
        self._seed([('a', 10, b'a')])
        source = ReplicaSource(self.src, 'close-src')
        target = ReplicaTarget(self.tgt, 'close-tgt')
        source.close()
        source.close()
        target.close()
        target.close()
        with self.assertRaises(RuntimeError):
            source.pull(1)
        with self.assertRaises(RuntimeError):
            source.freeze()
        with self.assertRaises(RuntimeError):
            target.receive(('close-tgt', 1, (), 'f'))


# ---------------------------------------------------------------------------
# Target validation and activation visibility
# ---------------------------------------------------------------------------

class TargetReceiveContractTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tgt = Path(self._tmp.name) / 'mirror.db'
        self.target = ReplicaTarget(self.tgt, 'rid')
        self.addCleanup(self.target.close)

    def test_receive_sequence_idempotency_and_error_matrix(self):
        p1 = ('rid', 1, (('put', 'P', 'a', b'a', 10, 10),), None)
        self.assertEqual(self.target.receive(p1), 1)
        # Re-delivery of the most recent identical page is idempotent.
        self.assertEqual(self.target.receive(p1), 1)
        self.assertIsNone(read_replica(self.tgt))  # not activated yet

        # Same page number, different content: rejected, progress unchanged.
        tampered = ('rid', 1,
                    (('put', 'P', 'a', b'TAMPERED', 10, 10),), None)
        with self.assertRaises(ValueError):
            self.target.receive(tampered)
        self.assertEqual(self.target.receive(p1), 1)

        # Wrong refresh identifier.
        wrong_rid = ('other', 1,
                     (('put', 'P', 'a', b'a', 10, 10),), None)
        with self.assertRaises(ValueError):
            self.target.receive(wrong_rid)

        # Skip a page (expected 2, got 3).
        gap = ('rid', 3, (('put', 'P', 'c', b'c', 10, 10),), None)
        with self.assertRaises(ValueError):
            self.target.receive(gap)

        # Malformed shapes.
        with self.assertRaises(ValueError):
            self.target.receive(('rid', 1, [('put', 'P', 'a', b'a', 10, 10)],
                                 None))  # changes must be a tuple
        with self.assertRaises(ValueError):
            self.target.receive(('rid', 1,
                                 (('put', 'P', 'a', b'a', 10, 10),),
                                 'not-none'))  # ordinary page fence
        with self.assertRaises(ValueError):
            self.target.receive(('rid', 0, (), 'fence'))  # bad page_no
        with self.assertRaises(ValueError):
            self.target.receive(('rid', 1, (('bogus', 'P', 'a'),), None))
        with self.assertRaises(ValueError):
            self.target.receive(('rid', 1, (
                ('put', 'P', 'big', b'x' * (64 * 1024 + 1), 10, 10),), None))

        # Advance to page 2.
        p2 = ('rid', 2, (('put', 'P', 'm', b'm', 20, 20),), None)
        self.assertEqual(self.target.receive(p2), 2)

        # Re-sending an older page is a stale-page error (even identical).
        with self.assertRaises(ValueError):
            self.target.receive(p1)
        # The tampered page 1 is still rejected.
        with self.assertRaises(ValueError):
            self.target.receive(tampered)

        # Ordered final page activates atomically.
        final = ('rid', 3, (), 'fence-xyz')
        self.assertEqual(self.target.receive(final), 3)
        snap = read_replica(self.tgt)
        self.assertEqual(snap, ('rid', 'fence-xyz', (
            ('P', 'a', b'a', 10, 10),
            ('P', 'm', b'm', 20, 20),
        )))

        # Final receipt replay is idempotent and cannot re-switch.
        self.assertEqual(self.target.receive(final), 3)
        with self.assertRaises(ValueError):
            self.target.receive(('rid', 3, (), 'fence-changed'))
        # New page after completion is rejected.
        with self.assertRaises(ValueError):
            self.target.receive(('rid', 4,
                                 (('put', 'P', 'z', b'z', 30, 30),), None))
        self.assertEqual(read_replica(self.tgt), snap)

    def test_reopen_target_continues_progress_and_replay(self):
        p1 = ('rid', 1, (('put', 'P', 'a', b'a', 10, 10),), None)
        self.assertEqual(self.target.receive(p1), 1)
        self.target.close()

        reopened = ReplicaTarget(self.tgt, 'rid')
        self.addCleanup(reopened.close)
        # The last received page is re-delivered after reopen: same number.
        self.assertEqual(reopened.receive(p1), 1)
        with self.assertRaises(ValueError):
            reopened.receive(('rid', 1,
                             (('put', 'P', 'a', b'changed', 10, 10),), None))
        p2 = ('rid', 2, (('put', 'P', 'm', b'm', 20, 20),), None)
        self.assertEqual(reopened.receive(p2), 2)
        final = ('rid', 3, (), 'fence-reopen')
        self.assertEqual(reopened.receive(final), 3)

        # Reopen again after activation; the final replay stays idempotent.
        reopened.close()
        again = ReplicaTarget(self.tgt, 'rid')
        self.addCleanup(again.close)
        self.assertEqual(again.receive(final), 3)
        self.assertEqual(read_replica(self.tgt)[1], 'fence-reopen')

    def test_delete_on_missing_key_is_noop_and_page_order_applies(self):
        order_path = Path(self._tmp.name) / 'order.db'
        target = ReplicaTarget(order_path, 'order')
        self.addCleanup(target.close)
        # Same-page put then delete leaves the key absent.
        page1 = ('order', 1, (
            ('put', 'P', 'k', b'value', 1, 1),
            ('delete', 'P', 'k'),
            ('delete', 'P', 'absent'),
        ), None)
        self.assertEqual(target.receive(page1), 1)
        # Delete then put leaves the key present with the put bytes.
        page2 = ('order', 2, (
            ('delete', 'P', 'k'),
            ('put', 'P', 'k', b'restored', 2, 2),
        ), None)
        self.assertEqual(target.receive(page2), 2)
        final = ('order', 3, (), 'fence-order')
        target.receive(final)
        self.assertEqual(read_replica(order_path)[2],
                         (('P', 'k', b'restored', 2, 2),))


class SequentialRefreshOnSameMirrorTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tgt = Path(self._tmp.name) / 'mirror.db'

    def test_sequential_refreshes_replace_activated_version(self):
        # First round: three rows activated as the previous version.
        r0 = ReplicaTarget(self.tgt, 'round0')
        self.addCleanup(r0.close)
        self.assertEqual(r0.receive(('round0', 1, (
            ('put', 'P', 'a', b'old-a', 100, 100),
            ('put', 'P', 'm', b'old-m', 100, 100),
            ('put', 'P', 'z', b'old-z', 200, 200),
        ), None)), 1)
        self.assertEqual(r0.receive(('round0', 2, (), 'fence0')), 2)
        self.assertEqual(
            [row[1] for row in read_replica(self.tgt)[2]],
            ['a', 'm', 'z'])

        # A new refresh id on the same mirror file builds from empty and
        # replaces the activated version only at its final page.
        r1 = ReplicaTarget(self.tgt, 'round1')
        self.addCleanup(r1.close)
        self.assertEqual(r1.receive(('round1', 1, (
            ('put', 'P', 'new', b'new-only', 300, 300),
        ), None)), 1)
        self.assertEqual(read_replica(self.tgt)[0], 'round0')  # old live
        self.assertEqual(r1.receive(('round1', 2, (), 'fence1')), 2)
        snap = read_replica(self.tgt)
        self.assertEqual(snap[0], 'round1')
        self.assertEqual(snap[1], 'fence1')
        self.assertEqual(snap[2], (('P', 'new', b'new-only', 300, 300),))

        # A completed (active) refresh does not block the next round...
        r2 = ReplicaTarget(self.tgt, 'round2')
        self.addCleanup(r2.close)
        self.assertEqual(r2.receive(('round2', 1, (
            ('put', 'P', 'x', b'x', 1, 1),), None)), 1)
        # ...but while round2 is still receiving, a third different id is
        # rejected because one database serves one refresh at a time.
        with self.assertRaises(RuntimeError):
            ReplicaTarget(self.tgt, 'round3')

    def test_target_open_does_not_block_source_writes_checkpoint_or_reads(self):
        src_dir = Path(self._tmp.name) / 'src'
        src_dir.mkdir()
        src_db = src_dir / 'intake.db'
        seed_rows(src_db, [('a', 100, b'one')])

        target = ReplicaTarget(self.tgt, 'keep-open')
        self.addCleanup(target.close)
        # The target stays open and has an unactivated normal page while the
        # source keeps ingesting, purging and checkpointing on other
        # connections.  Nothing on the target side touches the source path.
        target.receive(('keep-open', 1,
                        (('put', 'P', 'a', b'one', 100, 100),), None))

        intake = build_intake(src_db)
        try:
            ingest_point(intake, 'P', 'b', 101, b'two')
        finally:
            intake.close()
        self.assertEqual(purge_before(src_db, 101), 1)  # removes P/a@100
        self.assertEqual(checkpoint_truncate(src_db), 0)
        self.assertEqual(
            sorted((r[1] for r in source_table(src_db))), ['b'])
        # The target's staged/visible state is unaffected by source activity.
        self.assertIsNone(read_replica(self.tgt))
        target.receive(('keep-open', 2, (), 'fence-open'))
        self.assertEqual(read_replica(self.tgt)[2],
                         (('P', 'a', b'one', 100, 100),))


# ---------------------------------------------------------------------------
# Main caller acceptance scenario (the brief's public-entry walkthrough)
# ---------------------------------------------------------------------------

MAIN_RID = 'round-two-2026'
BASE_RID = 'baseline-v1'

OLD_A = b'P/a-old-payload'
OLD_M = b'P/m-payload'
OLD_Z = b'P/z-stable-payload'
NEW_A = b'P/a-NEW-payload-different-bytes'
ZERO = b'P/0-sorts-before-a'
POST = b'P/post-after-freeze'


class MainAcceptanceScenarioTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.src_dir = self.root / 'source-dir'
        self.tgt_dir = self.root / 'target-dir'
        self.src_dir.mkdir()
        self.tgt_dir.mkdir()
        self.src_db = self.src_dir / 'intake.db'
        self.tgt_db = self.tgt_dir / 'mirror.db'

        # The previous version: P/a and P/m at tick 100 (purgeable by tick
        # 101), P/z at tick 200 (survives that purge).
        seed_rows(self.src_db, [
            ('a', 100, OLD_A),
            ('m', 100, OLD_M),
            ('z', 200, OLD_Z),
        ])

    def _new_intake(self):
        return build_intake(self.src_db, ('P',))

    def test_full_brief_scenario_with_receipt_loss_and_moved_source(self):
        # ---- Phase 0: deliver P/a, P/m, P/z as the activated previous v1.
        base_src = ReplicaSource(self.src_db, BASE_RID)
        base_tgt = ReplicaTarget(self.tgt_db, BASE_RID)
        self.addCleanup(base_src.close)
        self.addCleanup(base_tgt.close)
        base_pages = drive_refresh(base_src, base_tgt, limit=16)
        self.assertEqual([p[1] for p in base_pages], [1, 2])
        previous = read_replica(self.tgt_db)
        self.assertEqual(previous[0], BASE_RID)
        self.assertEqual(previous[2], (
            ('P', 'a', OLD_A, 100, 100),
            ('P', 'm', OLD_M, 100, 100),
            ('P', 'z', OLD_Z, 200, 200),
        ))
        base_src.close()
        base_tgt.close()

        # ---- Phase 1: next round, limit=1 prefetch of the Python-min key.
        source = ReplicaSource(self.src_db, MAIN_RID)
        target = ReplicaTarget(self.tgt_db, MAIN_RID)
        page1 = source.pull(1)
        self.assertEqual(page1, (
            MAIN_RID, 1, (('put', 'P', 'a', OLD_A, 100, 100),), None))
        self.assertEqual(target.receive(page1), 1)
        # Normal pages do not change the inspection-visible version.
        self.assertEqual(read_replica(self.tgt_db)[0], BASE_RID)

        # ---- Crash point: target committed, source ack lost; close/reopen.
        source.close()
        target.close()
        source = ReplicaSource(self.src_db, MAIN_RID)
        target = ReplicaTarget(self.tgt_db, MAIN_RID)
        self.addCleanup(source.close)
        self.addCleanup(target.close)

        page1_again = source.pull(1)
        self.assertEqual(page1_again, page1)  # exact same page across reopen
        self.assertEqual(target.receive(page1_again), 1)  # no re-apply

        # Negative deliveries at the pause.
        with self.assertRaises(ValueError):
            target.receive((MAIN_RID, 1,
                            (('put', 'P', 'a', b'byte-flipped', 100, 100),),
                            None))
        with self.assertRaises(ValueError):
            target.receive((MAIN_RID, 3,
                            (('put', 'P', 'm', OLD_M, 100, 100),), None))
        with self.assertRaises(ValueError):
            target.receive((MAIN_RID, 0, (), 'x'))
        with self.assertRaises(ValueError):
            target.receive(('some-other-refresh', 1,
                            (('put', 'P', 'a', OLD_A, 100, 100),), None))
        with self.assertRaises(ValueError):
            source.pull(2)  # unacked page must keep its original limit
        self.assertEqual(source.pull(1), page1_again)
        # The independent reader still serves the previous version throughout.
        self.assertEqual(read_replica(self.tgt_db), previous)
        # The valid replay still returns the same page number.
        self.assertEqual(target.receive(page1_again), 1)

        source.ack(1)
        target.close()  # the target object is closed before the source cleanup

        # ---- First cleanup: remove old P/a and P/m (count == 2).
        deleted_first = purge_before(self.src_db, 101)
        self.assertEqual(deleted_first, 2)
        self.assertEqual(source_table(self.src_db), (
            ('P', 'z', OLD_Z, 200, 200),))

        # A fresh MultiPeerIntake instance (the original seeding instance was
        # closed long ago) re-admits P/a with new payload AND intervals, and
        # admits P/0 whose key sorts before the already scanned P/a.  Caller
        # ticks stay non-decreasing inside the new instance: P/a at 300 then
        # P/0 at 900.
        intake = self._new_intake()
        try:
            ingest_point(intake, 'P', 'a', 300, NEW_A)
            ingest_point(intake, 'P', '0', 900, ZERO)
        finally:
            intake.close()

        # Independent checkpoint must succeed despite the paused refresh.
        self.assertEqual(checkpoint_truncate(self.src_db), 0)

        # ---- Target reopens and continues prefetch.
        target = ReplicaTarget(self.tgt_db, MAIN_RID)
        self.addCleanup(target.close)
        self.assertEqual(read_replica(self.tgt_db)[0], BASE_RID)

        page2 = source.pull(1)
        self.assertEqual(page2, (
            MAIN_RID, 2, (('put', 'P', 'z', OLD_Z, 200, 200),), None))
        self.assertEqual(target.receive(page2), 2)
        source.ack(2)

        self.assertIsNone(source.pull(1))  # prefetch exhausted
        fence = source.freeze()
        self.assertIsInstance(fence, str)
        self.assertTrue(1 <= len(fence) <= 64)
        # At freeze the source is exactly P/0, new P/a, P/z.
        self.assertEqual(
            [(row[0], row[1]) for row in source_table(self.src_db)],
            [('P', '0'), ('P', 'a'), ('P', 'z')])

        # ---- Post-freeze changes must not move this delivery.
        deleted_second = purge_before(self.src_db, 900)
        self.assertEqual(deleted_second, 2)  # new P/a[300] and P/z[200]
        intake2 = self._new_intake()
        try:
            ingest_point(intake2, 'P', 'post', 900, POST)
        finally:
            intake2.close()
        self.assertEqual(
            [(row[0], row[1], row[2]) for row in source_table(self.src_db)],
            [('P', '0', ZERO), ('P', 'post', POST)])

        # Reopen the source; the fence is unchanged.
        source.close()
        source = ReplicaSource(self.src_db, MAIN_RID)
        self.addCleanup(source.close)
        self.assertEqual(source.freeze(), fence)

        # ---- Correction pages: P/0 (never prefetched) and new P/a (changed).
        correction1 = source.pull(1)
        self.assertEqual(correction1[1], 3)
        self.assertEqual(correction1[2], (
            ('put', 'P', '0', ZERO, 900, 900),))
        self.assertIsNone(correction1[3])
        self.assertEqual(target.receive(correction1), 3)
        source.ack(3)

        correction2 = source.pull(1)
        self.assertEqual(correction2[1], 4)
        self.assertEqual(correction2[2], (
            ('put', 'P', 'a', NEW_A, 300, 300),))
        self.assertEqual(target.receive(correction2), 4)
        source.ack(4)

        # P/z was prefetched unchanged: no correction for it.
        final_page = source.pull(1)
        self.assertEqual(final_page[1], 5)
        self.assertEqual(final_page[2], ())
        self.assertEqual(final_page[3], fence)

        # ---- Close the source and move its whole directory away BEFORE the
        # target receives the final page: the target must not need the source.
        source.close()
        moved_dir = Path(str(self.src_dir) + '.moved')
        os.rename(self.src_dir, moved_dir)
        self.assertFalse(self.src_dir.exists())

        self.assertEqual(target.receive(final_page), 5)
        switched = read_replica(self.tgt_db)
        self.assertEqual(switched[0], MAIN_RID)
        self.assertEqual(switched[1], fence)
        self.assertEqual(switched[2], (
            ('P', '0', ZERO, 900, 900),
            ('P', 'a', NEW_A, 300, 300),
            ('P', 'z', OLD_Z, 200, 200),
        ))
        identities = [(r[0], r[1]) for r in switched[2]]
        self.assertNotIn(('P', 'm'), identities)
        self.assertNotIn(('P', 'post'), identities)
        a_row = next(row for row in switched[2] if row[1] == 'a')
        self.assertEqual(a_row[2], NEW_A)  # never the old P/a bytes

        # ---- Restore the source directory; simulate the final receipt lost.
        os.rename(moved_dir, self.src_dir)
        self.assertTrue(self.src_dir.exists())
        target.close()
        source2 = ReplicaSource(self.src_db, MAIN_RID)
        target2 = ReplicaTarget(self.tgt_db, MAIN_RID)
        self.addCleanup(source2.close)
        self.addCleanup(target2.close)

        refinal = source2.pull(1)  # final page was never acked
        self.assertEqual(refinal, final_page)
        self.assertEqual(target2.receive(refinal), 5)  # idempotent, no switch
        self.assertEqual(read_replica(self.tgt_db), switched)
        source2.ack(5)
        self.assertIsNone(source2.pull(1))
        target2.close()
        source2.close()

        # The inspection read keeps showing the same frozen version.
        self.assertEqual(read_replica(self.tgt_db), switched)


# ---------------------------------------------------------------------------
# Source-directory size boundary with 24 full payload rows
# ---------------------------------------------------------------------------

class FullPayloadSizeBoundaryTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.src_dir = self.root / 'size-src'
        self.tgt_dir = self.root / 'size-tgt'
        self.src_dir.mkdir()
        self.tgt_dir.mkdir()
        self.src_db = self.src_dir / 'sized.db'
        self.tgt_db = self.tgt_dir / 'mirror.db'

        enable_wal(self.src_db)
        intake = build_intake(self.src_db, ('P',))
        try:
            for i in range(24):
                tag = f'FULL-{i:02d}-'.encode('ascii')
                payload = tag + b'x' * (64 * 1024 - len(tag))
                ingest_point(intake, 'P', f'e{i:02d}', 100 + i, payload)
        finally:
            intake.close()

        # Baseline: the same directory checkpointed before the refresh.
        self.assertEqual(checkpoint_truncate(self.src_db), 0)
        self.baseline_size = directory_size(self.src_dir)
        self.baseline_db_size = self.src_db.stat().st_size

    def test_first_page_pause_growth_and_repull_bytes(self):
        target = ReplicaTarget(self.tgt_db, 'size-rid')
        source = ReplicaSource(self.src_db, 'size-rid')
        self.addCleanup(target.close)
        self.addCleanup(source.close)

        page = source.pull(1)
        self.assertEqual(page[1], 1)
        change = page[2][0]
        self.assertEqual(change[0], 'put')
        self.assertEqual((change[1], change[2]), ('P', 'e00'))
        self.assertEqual(len(change[3]), 64 * 1024)
        page_payload_bytes = sum(
            len(c[3]) for c in page[2] if c[0] == 'put')
        self.assertEqual(page_payload_bytes, 64 * 1024)
        self.assertEqual(target.receive(page), 1)

        # Close both ends before acknowledgement and reopen.
        source.close()
        target.close()
        source = ReplicaSource(self.src_db, 'size-rid')
        target = ReplicaTarget(self.tgt_db, 'size-rid')
        self.addCleanup(source.close)
        self.addCleanup(target.close)

        # Independent checkpoint at the pause must succeed.
        self.assertEqual(checkpoint_truncate(self.src_db), 0)
        grown_size = directory_size(self.src_dir)
        growth = grown_size - self.baseline_size
        budget = 256 * 1024 + page_payload_bytes
        self.assertLessEqual(
            growth, budget,
            f'source directory grew {growth} bytes, budget {budget}')
        # Refresh reads never write the source database file itself.
        self.assertEqual(self.src_db.stat().st_size, self.baseline_db_size)

        # Re-pull the unacked page: identical size and exact content.
        again = source.pull(1)
        self.assertEqual(again, page)
        self.assertEqual(len(again[2][0][3]), 64 * 1024)
        self.assertEqual(again[2][0][3], change[3])
        # The target replay is the same page number without re-applying.
        self.assertEqual(target.receive(again), 1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
