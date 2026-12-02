"""Caller acceptance tests for incident_archive.

These tests exercise the brief's on-call scenario end to end through the real
``MultiPeerIntake`` entry (WAL database, seeded deterministic calibrations),
the three-media layout and its failure/byte-cost contracts, the independent
catalog/receipt workflow after the source SQLite file is removed, and the
512-full-payload streaming heap/capacity budget.
"""
import hashlib
import os
import sqlite3
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, MultiPeerIntake, Sample
from incident_archive import (
    BLOCK_SIZE,
    MAX_CATALOG_BYTES,
    MAX_SEAL_ROWS,
    DirectoryMedia,
    IncidentArchive,
    seal_incident,
)
import incident_archive as ia


NAMES = ('M1', 'M2', 'M3')
SEAL_START, SEAL_END = 95, 110


# ---------------------------------------------------------------------------
# Media fakes and instrumentation
# ---------------------------------------------------------------------------

class DictMedia:
    """In-memory media object with the required put/get interface."""

    def __init__(self):
        self.store = {}
        self.put_calls = 0
        self.get_calls = 0

    def put(self, key, data):
        if not key:
            raise ValueError('empty key')
        if not data:
            raise ValueError('empty data')
        if len(data) > BLOCK_SIZE:
            raise ValueError('object too large')
        self.put_calls += 1
        self.store[key] = bytes(data)

    def get(self, key):
        self.get_calls += 1
        if key not in self.store:
            raise KeyError(key)
        return self.store[key]


class WriteMeter:
    """Wrap a media object and accumulate actual put bytes/calls."""

    def __init__(self, inner):
        self.inner = inner
        self.written = 0
        self.put_calls = 0

    def put(self, key, data):
        self.written += len(data)
        self.put_calls += 1
        return self.inner.put(key, data)

    def get(self, key):
        return self.inner.get(key)


class ReadCounter:
    """Count bytes the reader actually receives from this media mapping."""

    def __init__(self, target):
        self.target = target
        self.bytes_returned = 0
        self.get_calls = 0

    def get(self, key):
        data = self.target.get(key)
        self.get_calls += 1
        self.bytes_returned += len(data)
        return data

    def put(self, key, data):
        return self.target.put(key, data)


class FaultMedia:
    """A medium that is either offline (get raises) or returns bad blocks."""

    def __init__(self, inner, mode):
        assert mode in ('down', 'bad')
        self.inner = inner
        self.mode = mode
        self.get_calls = 0

    def put(self, key, data):
        return self.inner.put(key, data)

    def get(self, key):
        self.get_calls += 1
        if self.mode == 'down':
            raise OSError('simulated medium offline')
        self.inner.get(key)  # prove the underlying object is reachable
        # Arbitrary corrupt bytes within the 8192 contract.
        return b'\x5a' * BLOCK_SIZE


class ToggleMedia:
    """Media wrapper whose availability/corruption can flip between queries."""

    def __init__(self, inner):
        self.inner = inner
        self.offline = False
        self.bad = False
        self.get_calls = 0

    def put(self, key, data):
        return self.inner.put(key, data)

    def get(self, key):
        self.get_calls += 1
        if self.offline:
            raise OSError('medium toggled offline')
        data = self.inner.get(key)
        if self.bad:
            return b'\xa5' * BLOCK_SIZE
        return data


class CommitOnFirstPutMedia:
    """Commit one extra matching row from another connection on first write."""

    def __init__(self, inner, db_path, row):
        self.inner = inner
        self.db_path = str(db_path)
        self.row = row
        self.fired = False

    def put(self, key, data):
        if not self.fired:
            self.fired = True
            con = sqlite3.connect(self.db_path)
            try:
                con.execute('PRAGMA busy_timeout = 5000')
                con.execute(
                    'INSERT INTO accepted (peer, event_id, payload, earliest, latest) '
                    'VALUES (?, ?, ?, ?, ?)', self.row)
                con.commit()
            finally:
                con.close()
        return self.inner.put(key, data)

    def get(self, key):
        return self.inner.get(key)


class FailPutMedia:
    """Fail ``put`` with OSError after ``fail_at`` calls on this medium."""

    def __init__(self, inner, fail_at):
        self.inner = inner
        self.fail_at = fail_at
        self.calls = 0

    def put(self, key, data):
        self.calls += 1
        if self.calls >= self.fail_at:
            raise OSError('simulated medium write failure')
        return self.inner.put(key, data)

    def get(self, key):
        return self.inner.get(key)


class SpyMedia:
    """Media that records access; any get is a test failure for scope checks."""

    def __init__(self):
        self.get_calls = 0
        self.put_calls = 0

    def put(self, key, data):
        self.put_calls += 1
        raise AssertionError('constructor/validation must not write media')

    def get(self, key):
        self.get_calls += 1
        raise AssertionError('this query path must not read media')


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


def build_intake(path, peers):
    """Real MultiPeerIntake with a zero-width calibration: remote t -> [t, t]."""
    addresses = {name: ('127.0.0.1', 32000 + index)
                 for index, name in enumerate(peers)}
    intake = MultiPeerIntake(
        path, addresses, bind_host='127.0.0.1',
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


def independent_layout(sealed_rows):
    """Reproduce the spec's concat/block segmentation in the test process."""
    offsets = {}
    position = 0
    for peer, event_id, payload, _earliest, _latest in sealed_rows:
        offsets[(peer, event_id)] = (position, len(payload))
        position += len(payload)
    block_count = (position + BLOCK_SIZE - 1) // BLOCK_SIZE if position else 0
    return position, block_count, offsets


def blocks_touched(offsets, identity):
    offset, length = offsets[identity]
    if length == 0:
        return set()
    return set(range(offset // BLOCK_SIZE,
                     (offset + length - 1) // BLOCK_SIZE + 1))


def make_disk_media(root, names=NAMES, meters=True):
    """Create three DirectoryMedia (plus optional write meters) under root."""
    disks = {}
    media = {}
    for index, name in enumerate(names):
        disk = DirectoryMedia(Path(root) / f'media-{index}-{name}')
        disks[name] = disk
        media[name] = WriteMeter(disk) if meters else disk
    return disks, media


# ---------------------------------------------------------------------------
# Main caller acceptance scenario
# ---------------------------------------------------------------------------

CROSS_PAYLOAD = (b'CROSS-BLOCK-BOUNDARY-PAYLOAD-' * 1000)[:20000]
R_END_PAYLOAD = b'ARCHIVE-END-SHORT'


def expected_main_sealed_rows():
    """The rows the seal must select, already in Python (peer, event_id) order."""
    return [
        ('P', 'P-01-cross', CROSS_PAYLOAD, 100, 100),
        ('P', 'P-02-zero', b'', 100, 100),
        ('P', 'P-03-at95', b'edge-at-95', 95, 95),
        ('P', 'P-04-at110', b'edge-at-110', 110, 110),
        ('R', 'R-01-mid', b'R-mid-payload', 105, 105),
        ('R', 'R-02-end', R_END_PAYLOAD, 108, 108),
    ]


class MainAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.db_path = self.root / 'incident.db'
        enable_wal(self.db_path)

        self.intake = build_intake(self.db_path, ['P', 'R'])
        self.addCleanup(self.intake.close)

        # Ingest through the real entry in non-decreasing caller-tick order
        # (the intake rejects a backwards clock; equal ticks may repeat).
        # Large P payloads outside [95,110] are the non-matching neighbours.
        ingest_point(self.intake, 'P', 'P-90-old50', 50, b'OLD' * 10000)
        ingest_point(self.intake, 'P', 'P-91-old94', 94, b'OLD94' * 8000)
        ingest_point(self.intake, 'P', 'P-03-at95', 95, b'edge-at-95')
        # The [100,100] evidence: a payload crossing logical block boundaries
        # and a zero-byte row whose latest is exactly 100.
        ingest_point(self.intake, 'P', 'P-01-cross', 100, CROSS_PAYLOAD)
        ingest_point(self.intake, 'P', 'P-02-zero', 100, b'')
        ingest_point(self.intake, 'R', 'R-01-mid', 105, b'R-mid-payload')
        ingest_point(self.intake, 'R', 'R-02-end', 108, R_END_PAYLOAD)
        ingest_point(self.intake, 'P', 'P-04-at110', 110, b'edge-at-110')
        ingest_point(self.intake, 'P', 'P-92-future111', 111, b'FUTURE' * 7000)

        self.expected = expected_main_sealed_rows()
        self.body_len, self.m, self.offsets = independent_layout(self.expected)
        self.assertEqual(self.body_len, 20051)
        self.assertEqual(self.m, 3)
        self.k_p100 = len(blocks_touched(self.offsets, ('P', 'P-01-cross'))
                          | blocks_touched(self.offsets, ('P', 'P-02-zero')))
        self.assertEqual(self.k_p100, 3)
        self.k_rend = len(blocks_touched(self.offsets, ('R', 'R-02-end')))
        self.assertEqual(self.k_rend, 1)

        self.duty_dir = self.root / 'duty'
        self.duty_dir.mkdir()

    def _seal_with_snapshot_hook(self):
        disks, media = make_disk_media(self.root)
        hook_row = ('P', 'P-zz-during-seal', b'during-seal', 100, 100)
        media['M1'] = CommitOnFirstPutMedia(media['M1'], self.db_path, hook_row)
        catalog, receipt = seal_incident(
            self.db_path, ['P', 'R'], SEAL_START, SEAL_END, media)
        return catalog, receipt, disks, media, hook_row

    def _verify_seal_and_save(self, catalog, receipt, disks, media):
        """Assertions for the snapshot seal plus duty-side file persistence."""
        self.assertTrue(media['M1'].fired)
        self.assertLessEqual(len(catalog), MAX_CATALOG_BYTES)
        self.assertRegex(receipt, r'^[0-9a-f]{64}$')
        self.assertEqual(receipt, hashlib.sha256(catalog).hexdigest())

        # The concurrent commit really landed in the source database...
        con = sqlite3.connect(str(self.db_path))
        try:
            late = con.execute(
                'SELECT payload, earliest, latest FROM accepted '
                'WHERE peer=? AND event_id=?',
                ('P', 'P-zz-during-seal')).fetchone()
        finally:
            con.close()
        self.assertEqual(late, (b'during-seal', 100, 100))

        # ...but the sealed view predates it: the catalog has exactly the six
        # intended rows and no late identity.
        parsed = ia._parse_catalog(catalog)
        self.assertEqual(len(parsed.rows), 6)
        self.assertEqual([(r.peer, r.event_id) for r in parsed.rows],
                         [(p, e) for p, e, *_ in self.expected])
        self.assertEqual(len(parsed.block_hashes), self.m)

        # Write-volume contract, accumulated per medium from actual put data.
        written = {}
        for name in NAMES:
            obj = media[name]
            meter = obj.inner if isinstance(obj, CommitOnFirstPutMedia) else obj
            written[name] = meter.written
        per_medium_cap = -(-(2 * self.m) // 3) * BLOCK_SIZE  # ceil(2M/3)*8192
        for name in NAMES:
            self.assertLessEqual(written[name], per_medium_cap,
                                 (name, written[name], per_medium_cap))
            # Each medium holds strictly less than the whole incident body.
            self.assertLess(written[name], self.body_len)
        total_written = sum(written.values())
        self.assertLessEqual(total_written, 2 * self.m * BLOCK_SIZE)
        self.assertEqual(total_written, 2 * self.body_len)  # two raw replicas
        # Exact balanced placement for M=3 pairs AB, AC, BC.
        self.assertEqual(written, {
            'M1': 2 * BLOCK_SIZE,
            'M2': BLOCK_SIZE + (self.body_len - 2 * BLOCK_SIZE),
            'M3': BLOCK_SIZE + (self.body_len - 2 * BLOCK_SIZE),
        })

        # Duty side saves catalog and receipt as independent files.
        catalog_file = self.duty_dir / 'catalog.bin'
        receipt_file = self.duty_dir / 'receipt.txt'
        catalog_file.write_bytes(catalog)
        receipt_file.write_text(receipt)
        return catalog_file, receipt_file

    def test_seal_snapshot_scope_catalog_receipt_and_writes(self):
        catalog, receipt, disks, media, _hook = self._seal_with_snapshot_hook()
        catalog_file, receipt_file = self._verify_seal_and_save(
            catalog, receipt, disks, media)
        self.assertTrue(catalog_file.exists())
        self.assertTrue(receipt_file.exists())

    def test_independent_reader_after_db_removal_and_all_fault_modes(self):
        catalog, receipt, disks, media, _hook = self._seal_with_snapshot_hook()
        catalog_file, receipt_file = self._verify_seal_and_save(
            catalog, receipt, disks, media)

        # Close the intake and remove the source SQLite database (plus WAL).
        self.intake.close()
        self._closed_intake = True
        self.db_path.unlink()
        for suffix in ('-wal', '-shm'):
            sidecar = Path(str(self.db_path) + suffix)
            if sidecar.exists():
                sidecar.unlink()
        self.assertFalse(self.db_path.exists())

        saved_catalog = catalog_file.read_bytes()
        saved_receipt = receipt_file.read_text()

        def fresh_reader_mapping(fault_name=None, mode=None):
            mapping = {}
            counters = {}
            for name in NAMES:
                target = DirectoryMedia(disks[name].directory)
                if fault_name == name:
                    target = FaultMedia(target, mode)
                counter = ReadCounter(target)
                mapping[name] = counter
                counters[name] = counter
            reader = IncidentArchive(saved_catalog, saved_receipt, mapping)
            return reader, counters

        expected_p100 = [
            ('P', 'P-01-cross', CROSS_PAYLOAD, 100, 100),
            ('P', 'P-02-zero', b'', 100, 100),
        ]
        expected_rend = [('R', 'R-02-end', R_END_PAYLOAD, 108, 108)]

        def assert_rows(reader, peer, query, expected, k):
            # The byte budget is per query call; zero the instrumentation so
            # earlier queries on the same reader/counters do not accumulate.
            for counter in counters.values():
                counter.bytes_returned = 0
                counter.get_calls = 0
            status, rows = reader.query(peer, *query)
            self.assertEqual(status, ia.STATUS_OK)
            self.assertEqual(len(rows), len(expected))
            for got, want in zip(rows, expected):
                self.assertEqual(got, want)
            # Result order is Python event_id order (already sorted here).
            self.assertEqual([r[1] for r in rows],
                             sorted(r[1] for r in expected))
            total_returned = sum(c.bytes_returned for c in counters.values())
            self.assertLessEqual(total_returned, 3 * k * BLOCK_SIZE,
                                 (peer, query, total_returned, 3 * k * BLOCK_SIZE))
            return total_returned

        # Healthy rebuilt reader (new media objects over the same disk dirs).
        reader, counters = fresh_reader_mapping()
        returned = assert_rows(reader, 'P', (100, 100), expected_p100, self.k_p100)
        self.assertLessEqual(returned, 2 * self.k_p100 * BLOCK_SIZE)
        assert_rows(reader, 'R', (108, 108), expected_rend, self.k_rend)

        # The full P seal range returns every sealed P row with untouched
        # original endpoints and bytes (endpoints are never clipped).
        status, rows = reader.query('P', SEAL_START, SEAL_END)
        self.assertEqual(status, 'ok')
        expected_p_all = [r for r in self.expected if r[0] == 'P']
        self.assertEqual(tuple(rows), tuple(expected_p_all))

        # Six fault repeats: each of the three media down, and each returning
        # arbitrary bad blocks.  Every query must still verify and return all
        # evidence, and the returned-byte budget must hold every time.
        for fault_name in NAMES:
            for mode in ('down', 'bad'):
                reader, counters = fresh_reader_mapping(fault_name, mode)
                returned_p = assert_rows(
                    reader, 'P', (100, 100), expected_p100, self.k_p100)
                returned_r = assert_rows(
                    reader, 'R', (108, 108), expected_rend, self.k_rend)
                print(f'fault {fault_name}/{mode}: P bytes={returned_p} '
                      f'R-end bytes={returned_r} budget P={3*self.k_p100*BLOCK_SIZE}')

    def test_all_media_down_empty_match_unavailable_and_same_reader_recovery(self):
        catalog, receipt, disks, _media, _hook = self._seal_with_snapshot_hook()
        self.intake.close()
        self.db_path.unlink()

        toggles = {name: ToggleMedia(DirectoryMedia(disks[name].directory))
                   for name in NAMES}
        reader = IncidentArchive(catalog, receipt, toggles)

        # R has no row in [95,99] inside the sealed range: trusted catalog
        # proves emptiness -> ok/() without touching any medium.
        for toggle in toggles.values():
            toggle.offline = True
        status, rows = reader.query('R', 95, 99)
        self.assertEqual((status, rows), ('ok', ()))
        self.assertEqual(sum(t.get_calls for t in toggles.values()), 0)

        # The originally matching P evidence is unavailable while all media are
        # offline: the whole query fails atomically with an empty tuple.
        status, rows = reader.query('P', 100, 100)
        self.assertEqual((status, rows), ('unavailable', ()))
        self.assertGreater(sum(t.get_calls for t in toggles.values()), 0)

        # Media recovers; the SAME reader object succeeds on retry.
        for toggle in toggles.values():
            toggle.offline = False
        status, rows = reader.query('P', 100, 100)
        self.assertEqual(status, 'ok')
        self.assertEqual(tuple(rows), (
            ('P', 'P-01-cross', CROSS_PAYLOAD, 100, 100),
            ('P', 'P-02-zero', b'', 100, 100),
        ))

        # Corruption on all media likewise yields unavailable, never partial.
        for toggle in toggles.values():
            toggle.bad = True
        status, rows = reader.query('P', 100, 100)
        self.assertEqual((status, rows), ('unavailable', ()))

    def test_tampered_catalog_and_out_of_scope_queries_never_read_media(self):
        catalog, receipt, _disks, _media, _hook = self._seal_with_snapshot_hook()
        spy = SpyMedia()
        with self.assertRaises(ValueError):
            IncidentArchive(catalog[:-1] + bytes([catalog[-1] ^ 0xFF]),
                            receipt, spy)
        with self.assertRaises(ValueError):
            IncidentArchive(catalog, '0' * 64, spy)
        with self.assertRaises(ValueError):
            IncidentArchive(b'not-a-catalog',
                            hashlib.sha256(b'not-a-catalog').hexdigest(), spy)
        self.assertEqual(spy.get_calls, 0)

        reader = IncidentArchive(catalog, receipt, spy)
        for call in (
            lambda: reader.query('Q', 100, 100),          # not a sealed peer
            lambda: reader.query('P', 94, 100),          # before sealed start
            lambda: reader.query('P', 100, 111),         # after sealed end
            lambda: reader.query('P', 101, 100),         # inverted range
            lambda: reader.query('', 100, 100),
        ):
            with self.assertRaises(ValueError):
                call()
        self.assertEqual(spy.get_calls, 0)

    def test_mid_write_failure_returns_nothing_and_new_media_set_redo(self):
        # First attempt: a medium fails halfway through writes.  OSError must
        # propagate and no catalog/receipt can be returned.
        fail_root = self.root / 'failed-attempt'
        fail_root.mkdir()
        media = {}
        for index, name in enumerate(NAMES):
            disk = DirectoryMedia(fail_root / f'm{index}')
            if name == 'M1':
                media[name] = FailPutMedia(disk, fail_at=2)
            else:
                media[name] = disk
        with self.assertRaises(OSError):
            seal_incident(self.db_path, ['P', 'R'], SEAL_START, SEAL_END, media)

        # The discarded set is not trusted; a brand-new set of empty media
        # with the same source database seals and verifies cleanly.
        redo_root = self.root / 'redo-attempt'
        redo_root.mkdir()
        redo_media = {name: DirectoryMedia(redo_root / f'm{index}')
                      for index, name in enumerate(NAMES)}
        catalog, receipt = seal_incident(
            self.db_path, ['P', 'R'], SEAL_START, SEAL_END, redo_media)
        reader = IncidentArchive(
            catalog, receipt,
            {name: DirectoryMedia(redo_root / f'm{index}')
             for index, name in enumerate(NAMES)})
        status, rows = reader.query('P', 100, 100)
        self.assertEqual(status, 'ok')
        self.assertEqual([r[1] for r in rows], ['P-01-cross', 'P-02-zero'])
        self.assertEqual(rows[0][2], CROSS_PAYLOAD)


# ---------------------------------------------------------------------------
# M = 0 / M = 1 and validation edge cases
# ---------------------------------------------------------------------------

class EdgeAndValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.db_path = self.root / 'edge.db'
        enable_wal(self.db_path)
        self.intake = build_intake(self.db_path, ['P'])
        self.addCleanup(self.intake.close)

    def test_empty_scope_and_zero_byte_only_rows_have_m_zero(self):
        media = {name: DictMedia() for name in NAMES}
        # No row intersects [2000, 3000].
        catalog, receipt = seal_incident(self.db_path, ['P'], 2000, 3000, media)
        parsed = ia._parse_catalog(catalog)
        self.assertEqual(parsed.rows, ())
        self.assertEqual(parsed.block_hashes, ())
        self.assertTrue(all(m.put_calls == 0 for m in media.values()))
        reader = IncidentArchive(catalog, receipt, media)
        self.assertEqual(reader.query('P', 2000, 3000), ('ok', ()))
        self.assertTrue(all(m.get_calls == 0 for m in media.values()))

        # A single zero-byte evidence row: M == 0 again, but the catalog names
        # the row and the query returns its empty payload with no media read.
        ingest_point(self.intake, 'P', 'zero-only', 50, b'')
        media2 = {name: DictMedia() for name in NAMES}
        catalog2, receipt2 = seal_incident(self.db_path, ['P'], 50, 50, media2)
        parsed2 = ia._parse_catalog(catalog2)
        self.assertEqual(len(parsed2.rows), 1)
        self.assertEqual(parsed2.block_hashes, ())
        self.assertTrue(all(m.put_calls == 0 for m in media2.values()))
        reader2 = IncidentArchive(catalog2, receipt2, media2)
        self.assertEqual(reader2.query('P', 50, 50),
                         ('ok', (('P', 'zero-only', b'', 50, 50),)))
        self.assertTrue(all(m.get_calls == 0 for m in media2.values()))

    def test_m_one_layout_caps_and_single_medium_faults(self):
        payload = b'single-block-payload'  # 20 bytes -> M = 1, short last block
        ingest_point(self.intake, 'P', 'tiny', 7, payload)
        meters = {name: WriteMeter(DictMedia()) for name in NAMES}
        catalog, receipt = seal_incident(self.db_path, ['P'], 0, 100, meters)
        parsed = ia._parse_catalog(catalog)
        self.assertEqual(len(parsed.block_hashes), 1)
        self.assertEqual(parsed.tail_len, len(payload))
        cap_one = BLOCK_SIZE  # ceil(2*1/3)*8192
        for name in NAMES:
            self.assertLessEqual(meters[name].written, cap_one)
        self.assertLessEqual(sum(m.written for m in meters.values()),
                             2 * BLOCK_SIZE)
        # The cycle assigns block 0 to the first pair (M1, M2); M3 is empty.
        self.assertEqual(meters['M1'].written, len(payload))
        self.assertEqual(meters['M2'].written, len(payload))
        self.assertEqual(meters['M3'].written, 0)

        k = 1
        for fault_name in NAMES:
            for mode in ('down', 'bad'):
                mapping = {}
                counters = {}
                for name in NAMES:
                    target = meters[name].inner
                    if name == fault_name:
                        target = FaultMedia(target, mode)
                    counter = ReadCounter(target)
                    mapping[name] = counter
                    counters[name] = counter
                reader = IncidentArchive(catalog, receipt, mapping)
                status, rows = reader.query('P', 7, 7)
                self.assertEqual(status, 'ok', (fault_name, mode, rows))
                self.assertEqual(rows, (('P', 'tiny', payload, 7, 7),))
                returned = sum(c.bytes_returned for c in counters.values())
                self.assertLessEqual(returned, 3 * k * BLOCK_SIZE)

    def test_full_size_single_block(self):
        payload = bytes([0xAB]) * BLOCK_SIZE  # exactly one full logical block
        ingest_point(self.intake, 'P', 'fullblock', 1, payload)
        media = {name: WriteMeter(DictMedia()) for name in NAMES}
        catalog, receipt = seal_incident(self.db_path, ['P'], 0, 10, media)
        parsed = ia._parse_catalog(catalog)
        self.assertEqual((len(parsed.block_hashes), parsed.tail_len), (1, BLOCK_SIZE))
        self.assertEqual(media['M1'].written, BLOCK_SIZE)
        self.assertEqual(media['M2'].written, BLOCK_SIZE)
        reader = IncidentArchive(catalog, receipt,
                                 {n: media[n].inner for n in NAMES})
        status, rows = reader.query('P', 1, 1)
        self.assertEqual(status, 'ok')
        self.assertEqual(rows[0][2], payload)

    def test_seal_input_validation(self):
        good_media = {name: DictMedia() for name in NAMES}
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, [], 0, 10, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, ['P'] * 2, 0, 10, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, [f'P{i}' for i in range(17)], 0, 10, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, 'P', 0, 10, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, [''], 0, 10, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, ['P'], 11, 10, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, ['P'], -1, 10, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, ['P'], 0, 10 ** 12 + 1, good_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, ['P'], 0, 10, {'M1': DictMedia(), 'M2': DictMedia()})
        bad_name_media = {name: DictMedia() for name in ('M1', 'M2', '')}
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, ['P'], 0, 10, bad_name_media)
        with self.assertRaises(ValueError):
            seal_incident(self.db_path, ['P'], 0, 10,
                          {n: object() for n in NAMES})

    def test_over_512_rows_rejected_before_media_writes(self):
        big_db = self.root / 'overcap.db'
        enable_wal(big_db)
        con = sqlite3.connect(str(big_db))
        con.execute(
            'CREATE TABLE accepted (peer TEXT NOT NULL, event_id TEXT NOT NULL, '
            'payload BLOB NOT NULL, earliest INTEGER NOT NULL, latest INTEGER NOT NULL, '
            'PRIMARY KEY (peer, event_id))')
        con.executemany(
            'INSERT INTO accepted VALUES (?,?,?,?,?)',
            [('P', f'e{i:04d}', b'x', 100, 100) for i in range(MAX_SEAL_ROWS + 1)])
        con.commit()
        con.close()
        media = {name: DictMedia() for name in NAMES}
        with self.assertRaises(ValueError):
            seal_incident(big_db, ['P'], 0, 10 ** 12, media)
        self.assertTrue(all(m.put_calls == 0 for m in media.values()))

    def test_payload_over_64kib_rejected(self):
        bad_db = self.root / 'bigpayload.db'
        enable_wal(bad_db)
        con = sqlite3.connect(str(bad_db))
        con.execute(
            'CREATE TABLE accepted (peer TEXT NOT NULL, event_id TEXT NOT NULL, '
            'payload BLOB NOT NULL, earliest INTEGER NOT NULL, latest INTEGER NOT NULL, '
            'PRIMARY KEY (peer, event_id))')
        con.execute('INSERT INTO accepted VALUES (?,?,?,?,?)',
                    ('P', 'huge', b'z' * (64 * 1024 + 1), 1, 1))
        con.commit()
        con.close()
        media = {name: DictMedia() for name in NAMES}
        with self.assertRaises(ValueError):
            seal_incident(bad_db, ['P'], 0, 10, media)

    def test_catalog_must_be_bytes_and_receipt_shape(self):
        media = {n: DictMedia() for n in NAMES}
        catalog, receipt = seal_incident(self.db_path, ['P'], 0, 100, media)
        reader_media = {n: media[n] for n in NAMES}
        with self.assertRaises(ValueError):
            IncidentArchive('not bytes', receipt, reader_media)
        with self.assertRaises(ValueError):
            IncidentArchive(catalog, 'ABCDEF' + '0' * 58, reader_media)
        with self.assertRaises(ValueError):
            IncidentArchive(catalog[:10], receipt, reader_media)
        with self.assertRaises(ValueError):
            IncidentArchive(catalog, 12345, reader_media)
        # Receipts persisted as 64 ASCII hex bytes or as 32 raw digest bytes
        # are accepted (the returned form remains the lowercase hex str).
        self.assertIsInstance(
            IncidentArchive(catalog, receipt.encode('ascii'), reader_media),
            IncidentArchive)
        self.assertIsInstance(
            IncidentArchive(catalog, hashlib.sha256(catalog).digest(), reader_media),
            IncidentArchive)


# ---------------------------------------------------------------------------
# 512 full payloads: streaming heap budget and capacity
# ---------------------------------------------------------------------------

class FullScaleHeapTests(unittest.TestCase):
    def test_512_full_payloads_stream_under_4mib_and_meet_caps(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / 'scale.db'
            enable_wal(db_path)

            # 512 independent 64 KiB rows through the real intake entry.
            # MultiPeerIntake keeps a 64-identity in-memory cap per instance,
            # so eight instances on the same committed database each ingest
            # 64 distinct identities; every row is committed by the entry.
            expected_payloads = {}
            for group in range(8):
                intake = build_intake(db_path, ['P'])
                try:
                    for j in range(64):
                        index = group * 64 + j
                        event_id = f'big-{index:04d}'
                        payload = bytes([index & 0xFF]) * (64 * 1024)
                        expected_payloads[event_id] = payload
                        ingest_point(intake, 'P', event_id, 100, payload)
                finally:
                    intake.close()

            # Disk media and meter wrappers exist before measurement.
            media_dirs = [root / f'media-{i}' for i in range(3)]
            meters = {
                name: WriteMeter(DirectoryMedia(media_dirs[i]))
                for i, name in enumerate(NAMES)
            }

            tracemalloc.start(25)
            try:
                baseline = tracemalloc.get_traced_memory()[0]
                catalog, receipt = seal_incident(
                    db_path, ['P'], 0, 10 ** 12, meters)
                _current, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            heap_delta = peak - baseline
            print(f'512 full rows: catalog={len(catalog)} bytes, '
                  f'tracemalloc peak-new={heap_delta} bytes '
                  f'({heap_delta / 1024 / 1024:.2f} MiB)')
            self.assertLessEqual(heap_delta, 4 * 1024 * 1024,
                                 f'heap peak {heap_delta} exceeds 4 MiB')
            self.assertLessEqual(len(catalog), MAX_CATALOG_BYTES)
            self.assertEqual(receipt, hashlib.sha256(catalog).hexdigest())

            m = 512 * (64 * 1024) // BLOCK_SIZE  # 4096 exact blocks
            self.assertEqual(m, 4096)
            per_medium_cap = -(-(2 * m) // 3) * BLOCK_SIZE
            written = {name: meters[name].written for name in NAMES}
            print('write bytes per medium:', written, 'cap per medium:', per_medium_cap,
                  'total:', sum(written.values()), 'total cap:', 2 * m * BLOCK_SIZE)
            for name in NAMES:
                self.assertLessEqual(written[name], per_medium_cap)
            self.assertLessEqual(sum(written.values()), 2 * m * BLOCK_SIZE)
            self.assertEqual(sum(written.values()), 2 * 512 * 64 * 1024)
            # Balanced cycle for M = 3k+1: M1/M2 carry 2731 blocks, M3 2730.
            self.assertEqual(written['M1'], 2731 * BLOCK_SIZE)
            self.assertEqual(written['M2'], 2731 * BLOCK_SIZE)
            self.assertEqual(written['M3'], 2730 * BLOCK_SIZE)

            # Full round-trip through rebuilt disk media with a read counter.
            counters = {name: ReadCounter(DirectoryMedia(media_dirs[i]))
                        for i, name in enumerate(NAMES)}
            reader = IncidentArchive(
                catalog, receipt,
                {name: counters[name] for name in NAMES})
            status, rows = reader.query('P', 100, 100)
            self.assertEqual(status, 'ok')
            self.assertEqual(len(rows), 512)
            event_ids = [row[1] for row in rows]
            self.assertEqual(event_ids, sorted(expected_payloads))
            for (peer, event_id, payload, earliest, latest), wanted in zip(
                    rows, (expected_payloads[eid] for eid in event_ids)):
                self.assertEqual(peer, 'P')
                self.assertEqual((earliest, latest), (100, 100))
                self.assertEqual(len(payload), 64 * 1024)
                self.assertEqual(payload, wanted)
            k = m  # every block is touched by the 512 non-empty payloads
            returned = sum(c.bytes_returned for c in counters.values())
            self.assertLessEqual(returned, 3 * k * BLOCK_SIZE)
            # Healthy first-replica reads fetch each block exactly once.
            self.assertEqual(returned, 512 * 64 * 1024)


if __name__ == '__main__':
    unittest.main(verbosity=2)
