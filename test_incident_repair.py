"""Caller acceptance tests for the offline incident-archive repair.

The original three-media archive (``seal_incident``) loses medium ``C`` for
good.  These tests exercise ``repair_incident`` and the repaired
``IncidentArchive(..., repair=(layout, layout_receipt))`` reader through the
public entries only:

* the six-row acceptance scenario with per-object corruption, exact append
  quotas and every single-medium down/bad-block failure afterwards;
* ``unrecoverable`` / ``no_capacity`` / mid-write ``OSError`` semantics with
  strict zero-write / no-new-receipt accounting;
* cross-archive and tampered layout rejection without any media read;
* a 512-row, 4096-block disk-backed repair measured under ``tracemalloc``.
"""
import base64
import hashlib
import json
import os
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, MultiPeerIntake, Sample
from incident_archive import (
    BLOCK_SIZE,
    STATUS_NO_CAPACITY,
    STATUS_OK,
    STATUS_UNAVAILABLE,
    STATUS_UNRECOVERABLE,
    DirectoryMedia,
    IncidentArchive,
    repair_incident,
    seal_incident,
)
import incident_archive as ia


ORIGINAL = ('A', 'B', 'C')
SURVIVORS = ('A', 'B')
SPARE = 'D'
ACTIVE = ('A', 'B', 'D')
ROW_IDS = ('a', 'b', 'c', 'd', 'e', 'f')


# ---------------------------------------------------------------------------
# Media fakes and instrumentation
# ---------------------------------------------------------------------------

class MemoryMedia:
    """In-memory media with put/get; corruption/offline state is injectable."""

    def __init__(self):
        self.store = {}
        self.put_calls = 0
        self.get_calls = 0
        self.offline = False
        # Keys whose get must return equal-length corrupt bytes.
        self.corrupt_keys = set()

    def put(self, key, data):
        if not key or not data or len(data) > BLOCK_SIZE:
            raise ValueError('bad put arguments')
        if key in self.store:
            raise ValueError('repair must never overwrite an existing key')
        self.put_calls += 1
        self.store[key] = bytes(data)

    def get(self, key):
        self.get_calls += 1
        if self.offline:
            raise OSError('simulated medium offline')
        if key not in self.store:
            raise KeyError(key)
        data = self.store[key]
        if key in self.corrupt_keys:
            # Equal-length arbitrary corrupt bytes.
            return bytes((b ^ 0xA5) & 0xFF for b in data)
        return data


class ReadMeter:
    """Count bytes actually returned (corrupt bytes included) for one query."""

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


class FailPutMedia:
    """Fail the nth put (1-based) with OSError; earlier puts still land."""

    def __init__(self, inner, fail_at):
        self.inner = inner
        self.fail_at = fail_at
        self.calls = 0

    def put(self, key, data):
        self.calls += 1
        if self.calls >= self.fail_at:
            raise OSError('simulated write failure')
        return self.inner.put(key, data)

    def get(self, key):
        return self.inner.get(key)


class SpyMedia:
    """Any access is a failure: constructor validation must not touch media."""

    def __init__(self):
        self.get_calls = 0
        self.put_calls = 0

    def put(self, key, data):
        self.put_calls += 1
        raise AssertionError('no writes allowed on this path')

    def get(self, key):
        self.get_calls += 1
        raise AssertionError('no reads allowed on this path')


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def build_intake(path, peer='P'):
    intake = MultiPeerIntake(
        path, {peer: ('127.0.0.1', 34001)}, bind_host='127.0.0.1',
        lifetime=10 ** 9, max_age=20, probe_timeout=1000)
    calibration = Calibration(10 ** 9)
    calibration.observe(Sample(0, 0, 0, 0))
    intake._calibrations[peer] = calibration
    return intake


def make_rows():
    """Six rows, each exactly one full 8192-byte logical block."""
    rows = []
    for index, event_id in enumerate(ROW_IDS):
        payload = bytes([0x10 + index]) * BLOCK_SIZE
        # Different ticks across the sealed scale.
        tick = 10 + 10 * index
        rows.append((event_id, payload, tick))
    return rows


def seal_six_rows(root):
    """Run the real intake + seal path; return catalog, receipt, disk map."""
    db_path = root / 'incident.db'
    intake = build_intake(db_path)
    try:
        for event_id, payload, tick in make_rows():
            status = intake.submit(
                'P', f'P/{event_id}', tick, payload, 10 ** 12, tick)
            assert status == 'accepted', status
    finally:
        intake.close()

    disks = {name: DirectoryMedia(root / f'orig-{name}') for name in ORIGINAL}
    catalog, receipt = seal_incident(db_path, ['P'], 0, 10 ** 12, disks)
    # The source SQLite is gone for the whole repair/query lifecycle.
    db_path.unlink()
    for suffix in ('-wal', '-shm'):
        sidecar = Path(str(db_path) + suffix)
        if sidecar.exists():
            sidecar.unlink()
    return catalog, receipt, disks


def block_index_of(catalog, event_id):
    parsed = ia._parse_catalog(catalog)
    for row in parsed.rows:
        if row.event_id == f'P/{event_id}':
            return row.offset // BLOCK_SIZE
    raise KeyError(event_id)


# ---------------------------------------------------------------------------
# Main acceptance scenario
# ---------------------------------------------------------------------------

class RepairAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.catalog, self.receipt, self.disks = seal_six_rows(self.root)
        self.parsed = ia._parse_catalog(self.catalog)
        self.archive_id = self.parsed.archive_id
        self.assertEqual(len(self.parsed.block_hashes), 6)
        # Six full blocks; balanced pairs over sorted media (A,B,C): block i
        # uses _PAIRS[i % 3], so blocks 0..5 pair as AB, AC, BC, AB, AC, BC.
        # Retiring C therefore leaves block 0/3 on AB and the other four with
        # only one surviving copy before repair.

    def _repair_media(self):
        """In-memory media seeded from the sealed disks; C is absent."""
        media = {}
        for name in SURVIVORS:
            media[name] = MemoryMedia()
            directory = Path(self.disks[name].directory)
            for path in directory.iterdir():
                # DirectoryMedia stores every object under its base64 key name;
                # recover the original key by decoding the file name.
                key = base64.urlsafe_b64decode(path.name).decode('utf-8')
                media[name].store[key] = path.read_bytes()
        media[SPARE] = MemoryMedia()
        return media

    def test_six_block_repair_quotas_corruption_and_all_fault_modes(self):
        media = self._repair_media()

        # P/a is block 0 (pair AB): corrupt its A replica.
        block_a = block_index_of(self.catalog, 'a')
        self.assertEqual(block_a, 0)
        self._corrupt_in_memory(media, 'A', f'{self.archive_id}.b0.r0')
        # P/d is block 3 (pair AB): corrupt its B replica.
        block_d = block_index_of(self.catalog, 'd')
        self.assertEqual(block_d, 3)
        self._corrupt_in_memory(media, 'B', f'{self.archive_id}.b3.r1')

        # Sanity: every block now has exactly one good survivor copy.  Blocks
        # on AC/BC pairs already lost their C copy; blocks 0 and 3 additionally
        # lose one AB copy to corruption.
        slots = {'A': 2, 'B': 1, 'D': 3}
        before = {name: media[name].put_calls for name in ACTIVE}
        status, layout, layout_receipt = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots=slots)
        self.assertEqual(status, STATUS_OK)
        self.assertIsInstance(layout, bytes)
        self.assertLessEqual(len(layout), 4 * 1024 * 1024)
        self.assertEqual(layout_receipt, hashlib.sha256(layout).hexdigest())
        self.assertRegex(layout_receipt, r'^[0-9a-f]{64}$')

        # Append quotas respected; no old object rewritten.  With C retired the
        # six blocks pair as AB, A-only, B-only, AB, A-only, B-only.  P/a loses
        # its A copy and P/d loses its B copy, so every block has exactly one
        # good survivor copy.  The survivor-first plan lands two appends on A,
        # one on B and three on the spare D — exactly the given quotas.
        appends = {name: media[name].put_calls - before[name]
                   for name in ACTIVE}
        for name in ACTIVE:
            self.assertLessEqual(appends[name], slots[name], name)
        self.assertEqual(sum(appends.values()), 6)
        self.assertEqual(appends, {'A': 2, 'B': 1, 'D': 3})
        self._assert_no_old_key_rewritten(media)
        self._assert_new_replica_is_on_a_different_medium(media)

        # Rebuild a layout-bound reader in fresh objects (another process would
        # do exactly this) and run the full fault matrix.
        expected_payloads = {event_id: payload
                             for event_id, payload, _tick in make_rows()}
        for fault in (None,) + ACTIVE:
            for mode in (None, 'down', 'bad'):
                if fault is None and mode is not None:
                    continue
                if fault is not None and mode is None:
                    continue
                reader_media, meters = self._reader_media_from_memory(
                    media, fault, mode)
                reader = IncidentArchive(
                    self.catalog, self.receipt, reader_media,
                    repair=(layout, layout_receipt))
                for event_id in ('a', 'd'):
                    self._narrow_query_ok(
                        reader, meters, event_id,
                        expected_payloads[event_id])

        # One medium answering but returning equal-length bad bytes for ALL
        # objects: still tolerated for the narrow queries.
        for fault in ACTIVE:
            reader_media, meters = self._reader_media_from_memory(
                media, fault, 'bad')
            reader = IncidentArchive(
                self.catalog, self.receipt, reader_media,
                repair=(layout, layout_receipt))
            self._narrow_query_ok(reader, meters, 'a', expected_payloads['a'])
            self._narrow_query_ok(reader, meters, 'd', expected_payloads['d'])

    def _corrupt_in_memory(self, media, name, key):
        media[name].corrupt_keys.add(key)

    def _assert_no_old_key_rewritten(self, media):
        # New keys use the repair shape; old keys keep the sealed shape.
        for name in ACTIVE:
            for key in media[name].store:
                self.assertTrue(
                    ia._OLD_KEY_RE.fullmatch(key)
                    or ia._NEW_KEY_RE.fullmatch(key), key)

    def _assert_new_replica_is_on_a_different_medium(self, media):
        """Every fresh object duplicates a block whose good copy is elsewhere."""
        for name in ACTIVE:
            for key in media[name].store:
                match = ia._NEW_KEY_RE.fullmatch(key)
                if match is None:
                    continue
                block_index = int(match.group(1))
                # The block must still keep an old replica on some OTHER active
                # medium; a new copy never lands on its good-copy medium.
                found_elsewhere = False
                for other in ACTIVE:
                    if other == name:
                        continue
                    for replica in ('r0', 'r1'):
                        old_key = f'{self.archive_id}.b{block_index}.{replica}'
                        if old_key in media[other].store:
                            found_elsewhere = True
                self.assertTrue(found_elsewhere, (name, key))

    def _reader_media_from_memory(self, media, fault, mode):
        mapping = {}
        meters = {}
        for name in ACTIVE:
            target = _MemoryView(media[name])
            if fault == name:
                target = _FaultMemoryView(media[name], mode)
            meter = ReadMeter(target)
            mapping[name] = meter
            meters[name] = meter
        return mapping, meters

    def _narrow_query_ok(self, reader, meters, event_id, expected_payload):
        tick = 10 + 10 * ROW_IDS.index(event_id)
        for meter in meters.values():
            meter.bytes_returned = 0
            meter.get_calls = 0
        status, rows = reader.query('P', tick, tick)
        self.assertEqual(status, STATUS_OK, (event_id, rows))
        self.assertEqual(len(rows), 1)
        peer, got_id, payload, earliest, latest = rows[0]
        self.assertEqual((peer, got_id), ('P', f'P/{event_id}'))
        self.assertEqual((earliest, latest), (tick, tick))
        self.assertEqual(payload, expected_payload)
        # One logical block per narrow query: budget 3 * 1 * 8192.
        total = sum(m.bytes_returned for m in meters.values())
        self.assertLessEqual(total, 3 * BLOCK_SIZE, (event_id, total))
        return total

    def test_old_layout_cannot_serve_when_c_retired_and_b_down(self):
        # Without a repair layout the original catalog routes block 0 through
        # its AB pair; with B offline and C absent the A copy of P/a is also
        # corrupt in this scenario, so the old reader must say unavailable.
        media = self._repair_media()
        media['A'].corrupt_keys.add(f'{self.archive_id}.b0.r0')

        old_media = {
            name: _MemoryView(media[name]) for name in ACTIVE
        }
        # The legacy reader routes block 0 only through its catalog pair AB.
        # With B offline and the A copy corrupt it has no verifiable replica;
        # the retired C is not part of that pair and cannot help anyway.
        old_media['B'] = _OfflineView(media['B'])
        old_media['C'] = _RetiredSpy()
        old_reader = IncidentArchive(self.catalog, self.receipt, old_media)
        status, rows = old_reader.query('P', 10, 10)
        self.assertEqual((status, rows), (STATUS_UNAVAILABLE, ()))
        self.assertEqual(old_media['C'].get_calls, 0)

        # After repair the same evidence is delivered with B offline.
        status, layout, layout_receipt = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots={'A': 4, 'B': 4, 'D': 4})
        self.assertEqual(status, STATUS_OK)
        repaired_media, _meters = self._reader_media_from_memory(
            media, 'B', 'down')
        reader = IncidentArchive(
            self.catalog, self.receipt, repaired_media,
            repair=(layout, layout_receipt))
        status, rows = reader.query('P', 10, 10)
        self.assertEqual(status, STATUS_OK)
        self.assertEqual(rows[0][2], bytes([0x10]) * BLOCK_SIZE)

    def test_unrecoverable_returns_no_writes(self):
        media = self._repair_media()
        # P/a (block 0, pair AB): corrupt BOTH survivor copies.
        media['A'].corrupt_keys.add(f'{self.archive_id}.b0.r0')
        media['B'].corrupt_keys.add(f'{self.archive_id}.b0.r1')
        slots = {'A': 10, 'B': 10, 'D': 10}
        result = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots=slots)
        self.assertEqual(result, (STATUS_UNRECOVERABLE, None, None))
        for name in ACTIVE:
            self.assertEqual(media[name].put_calls, 0)

    def test_zero_quota_is_no_capacity_without_writes(self):
        media = self._repair_media()
        # Restore the fully healthy state: with C gone, every block still has
        # at least one good survivor copy, but all six need a new replica.
        slots = {'A': 0, 'B': 0, 'D': 0}
        result = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots=slots)
        self.assertEqual(result, (STATUS_NO_CAPACITY, None, None))
        for name in ACTIVE:
            self.assertEqual(media[name].put_calls, 0)

    def test_spare_only_quota_matches_promise_when_survivors_have_room(self):
        # The capacity promise: survivor room must count; a zero spare quota
        # still succeeds when the two survivors can host every new replica.
        media = self._repair_media()
        # Pairs after retiring C: block0 AB, block1 A-only (needs B or D),
        # block2 B-only (needs A or D), block3 AB, block4 A-only, block5 B-only.
        slots = {'A': 3, 'B': 3, 'D': 0}
        status, layout, receipt = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots=slots)
        self.assertEqual(status, STATUS_OK)
        self.assertEqual(media[SPARE].put_calls, 0)
        self.assertIsNotNone(layout)
        self.assertEqual(receipt, hashlib.sha256(layout).hexdigest())

    def test_two_good_copies_need_no_write_and_exact_quota_accounting(self):
        media = self._repair_media()
        # Blocks 0 and 3 live on the AB pair and stay fully healthy with C
        # gone, so they already have two good copies and must not be rewritten.
        ab_blocks = {0, 3}
        before = {name: dict(media[name].store) for name in ACTIVE}
        status, layout, receipt = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots={'A': 4, 'B': 4, 'D': 4})
        self.assertEqual(status, STATUS_OK)
        # Only the four blocks that lost their C replica get new objects.
        self.assertEqual(sum(media[n].put_calls for n in ACTIVE), 4)
        for name in ACTIVE:
            # No pre-existing key changed.
            for key, value in before[name].items():
                self.assertEqual(media[name].store[key], value)
        parsed_layout = json.loads(layout.decode('utf-8'))
        for record in parsed_layout['blocks']:
            index = record['block']
            media_names = {loc[0] for loc in record['locs']}
            self.assertEqual(len(media_names), 2)
            if index in ab_blocks:
                self.assertEqual(media_names, {'A', 'B'})

    def test_failed_put_still_consumes_a_quota_attempt(self):
        # The capacity promise is about accepted plans; once writing starts a
        # failing put raises OSError.  Confirm a first-attempt failure on the
        # only medium that can hold a replica propagates and publishes nothing.
        media = self._repair_media()
        wrapped = dict(media)
        wrapped['D'] = FailPutMedia(media['D'], fail_at=1)
        # Zero survivor quota forces every new replica onto D.
        with self.assertRaises(OSError):
            repair_incident(
                self.catalog, self.receipt, wrapped,
                retired='C', spare='D', slots={'A': 0, 'B': 0, 'D': 10})

    def test_layout_structural_tampering_rejected_without_reads(self):
        media = self._repair_media()
        status, layout, receipt = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots={'A': 4, 'B': 4, 'D': 4})
        self.assertEqual(status, STATUS_OK)
        spy = {name: SpyMedia() for name in ACTIVE}

        def reject(mutated):
            blob = json.dumps(mutated, separators=(',', ':')).encode('utf-8')
            digest = hashlib.sha256(blob).hexdigest()
            with self.assertRaises(ValueError):
                IncidentArchive(self.catalog, self.receipt, spy,
                                repair=(blob, digest))

        # A location redirected onto the retired medium name.
        tampered = json.loads(layout.decode('utf-8'))
        tampered['media'] = ['A', 'B', 'X']
        reject(tampered)
        # A block claiming three locations.
        tampered = json.loads(layout.decode('utf-8'))
        tampered['blocks'][0]['locs'].append(tampered['blocks'][0]['locs'][0])
        reject(tampered)
        # An old key forged for another block index.
        tampered = json.loads(layout.decode('utf-8'))
        tampered['blocks'][0]['locs'][0][1] = f'{self.archive_id}.b9.r0'
        reject(tampered)
        # A new key from a foreign repair id.
        tampered = json.loads(layout.decode('utf-8'))
        tampered['blocks'][0]['locs'][0][1] = (
            f'{self.archive_id}.r{"0" * 32}.b0')
        reject(tampered)
        for name in ACTIVE:
            self.assertEqual(spy[name].get_calls, 0)

    def test_mid_write_failure_oserror_and_legacy_archive_still_intact(self):
        media = self._repair_media()
        wrapped = dict(media)
        wrapped['D'] = FailPutMedia(media['D'], fail_at=2)
        with self.assertRaises(OSError):
            repair_incident(
                self.catalog, self.receipt, wrapped,
                retired='C', spare='D',
                slots={'A': 0, 'B': 0, 'D': 10})
        # No layout/receipt was delivered; the original sealed layout still
        # answers every query within its original fault envelope (all three
        # original media healthy in that envelope).  Orphans on D are ignored.
        legacy_media = {name: _MemoryView(media[name]) for name in ACTIVE}
        # Rebuild a healthy C from the sealed disk for the legacy envelope.
        legacy_media['C'] = _HealthyDirectory(self.disks['C'])
        reader = IncidentArchive(self.catalog, self.receipt, legacy_media)
        for event_id, payload, tick in make_rows():
            status, rows = reader.query('P', tick, tick)
            self.assertEqual(status, STATUS_OK)
            self.assertEqual(rows[0][2], payload)

    def test_layout_rejection_and_three_media_down_unavailable(self):
        media = self._repair_media()
        status, layout, layout_receipt = repair_incident(
            self.catalog, self.receipt, media,
            retired='C', spare='D', slots={'A': 4, 'B': 4, 'D': 4})
        self.assertEqual(status, STATUS_OK)

        # Tampered layout: own receipt fails, no media read.
        spy = {name: SpyMedia() for name in ACTIVE}
        with self.assertRaises(ValueError):
            IncidentArchive(
                self.catalog, self.receipt, spy,
                repair=(layout[:-1] + bytes([layout[-1] ^ 0x01]),
                        layout_receipt))
        for name in ACTIVE:
            self.assertEqual(spy[name].get_calls, 0)

        # Layout bound to a different archive: rejected even with valid receipt.
        other_root = self.root / 'other'
        other_root.mkdir()
        other_catalog, other_receipt, _other_disks = seal_six_rows(other_root)
        with self.assertRaises(ValueError):
            IncidentArchive(
                other_catalog, other_receipt, spy,
                repair=(layout, layout_receipt))

        # Layout receipt of the wrong shape.
        with self.assertRaises(ValueError):
            IncidentArchive(
                self.catalog, self.receipt, spy,
                repair=(layout, 'z' * 64))

        # All three valid media down: non-empty match -> unavailable, then the
        # same reader retries successfully after recovery.
        reader_media, meters = self._reader_media_from_memory(
            media, None, None)
        for target in reader_media.values():
            # ReadMeter -> _MemoryView -> the shared MemoryMedia state holder.
            target.target.inner.offline = True
        reader = IncidentArchive(
            self.catalog, self.receipt, reader_media,
            repair=(layout, layout_receipt))
        self.assertEqual(reader.query('P', 10, 10),
                         (STATUS_UNAVAILABLE, ()))
        for target in reader_media.values():
            target.target.inner.offline = False
        status, rows = reader.query('P', 10, 10)
        self.assertEqual(status, STATUS_OK)
        self.assertEqual(rows[0][2], bytes([0x10]) * BLOCK_SIZE)

        # Empty/zero-byte matches never read media even with media all down.
        for target in reader_media.values():
            target.target.inner.offline = True
        for meter in meters.values():
            meter.get_calls = 0
            meter.bytes_returned = 0
        status, rows = reader.query('P', 900, 910)
        self.assertEqual((status, rows), (STATUS_OK, ()))
        self.assertEqual(sum(m.get_calls for m in meters.values()), 0)

    def test_argument_validation_touches_no_media(self):
        media = self._repair_media()
        spy = {name: SpyMedia() for name in ACTIVE}
        good_slots = {'A': 1, 'B': 1, 'D': 1}

        def call(**overrides):
            kwargs = dict(
                catalog=self.catalog, receipt=self.receipt, media=spy,
                retired='C', spare='D', slots=good_slots)
            kwargs.update(overrides)
            return repair_incident(**kwargs)

        with self.assertRaises(ValueError):
            call(catalog=b'not-a-catalog')
        with self.assertRaises(ValueError):
            call(receipt='0' * 64)
        with self.assertRaises(ValueError):
            call(retired='A')  # still present, not the retired name
        with self.assertRaises(ValueError):
            call(spare='B')  # spare must be outside the catalog
        with self.assertRaises(ValueError):
            call(retired='C', spare='C')
        with self.assertRaises(ValueError):
            call(slots={'A': 1, 'B': 1, 'X': 1})
        with self.assertRaises(ValueError):
            call(slots={'A': True, 'B': 1, 'D': 1})  # bool is not an int quota
        with self.assertRaises(ValueError):
            call(slots={'A': -1, 'B': 1, 'D': 1})
        with self.assertRaises(ValueError):
            call(slots={'A': 4097, 'B': 1, 'D': 1})
        with self.assertRaises(ValueError):
            call(media={name: SpyMedia() for name in ('A', 'B')})
        for name in ACTIVE:
            self.assertEqual(spy[name].get_calls, 0)
            self.assertEqual(spy[name].put_calls, 0)

    def test_empty_archive_repairs_with_zero_quota(self):
        db_path = self.root / 'empty.db'
        intake = build_intake(db_path)
        intake.close()
        empty_disks = {name: DirectoryMedia(self.root / f'empty-{name}')
                       for name in ORIGINAL}
        catalog, receipt = seal_incident(
            db_path, ['P'], 500, 600, empty_disks)
        media = {name: MemoryMedia() for name in ACTIVE}
        status, layout, layout_receipt = repair_incident(
            catalog, receipt, media, retired='C', spare='D',
            slots={'A': 0, 'B': 0, 'D': 0})
        self.assertEqual(status, STATUS_OK)
        self.assertEqual(layout_receipt, hashlib.sha256(layout).hexdigest())
        for name in ACTIVE:
            self.assertEqual(media[name].put_calls, 0)
        reader = IncidentArchive(
            catalog, receipt, {name: SpyMedia() for name in ACTIVE},
            repair=(layout, layout_receipt))
        self.assertEqual(reader.query('P', 500, 600), (STATUS_OK, ()))


class _MemoryView:
    """Read/write view over a MemoryMedia; subclasses add fault behaviour."""

    def __init__(self, inner):
        self.inner = inner

    def put(self, key, data):
        return self.inner.put(key, data)

    def get(self, key):
        return self.inner.get(key)


class _FaultDirectory:
    """Wrap a DirectoryMedia to be offline or return equal-length bad bytes."""

    def __init__(self, inner, mode):
        self.inner = inner
        self.mode = mode

    def put(self, key, data):
        return self.inner.put(key, data)

    def get(self, key):
        if self.mode == 'down':
            raise OSError('simulated medium offline')
        data = self.inner.get(key)
        return bytes((b ^ 0x5A) & 0xFF for b in data)


class _FaultMemoryView(_MemoryView):
    def __init__(self, inner, mode):
        super().__init__(inner)
        self.mode = mode

    def get(self, key):
        if self.mode == 'down':
            raise OSError('simulated medium offline')
        data = self.inner.get(key)
        return bytes((b ^ 0x5A) & 0xFF for b in data)


class _OfflineView(_MemoryView):
    def get(self, key):
        raise OSError('simulated medium offline')


class _RetiredSpy:
    def __init__(self):
        self.get_calls = 0

    def put(self, key, data):
        raise AssertionError('retired medium is read-only here')

    def get(self, key):
        self.get_calls += 1
        raise OSError('medium C permanently retired')


class _HealthyDirectory:
    def __init__(self, disk):
        self.disk = disk

    def put(self, key, data):
        raise AssertionError('legacy envelope is read-only')

    def get(self, key):
        return DirectoryMedia(self.disk.directory).get(key)


# ---------------------------------------------------------------------------
# Full-scale disk-backed repair with heap measurement
# ---------------------------------------------------------------------------

class FullScaleRepairTests(unittest.TestCase):
    def test_512_rows_disk_repair_heap_peak_and_narrow_query_budget(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / 'scale.db'
            # 512 independent 64 KiB rows through eight real intake instances,
            # each with its own tick so a closed one-tick query selects exactly
            # one row (and therefore exactly eight logical blocks).
            for group in range(8):
                intake = build_intake(db_path)
                try:
                    for j in range(64):
                        index = group * 64 + j
                        event_id = f'big-{index:04d}'
                        payload = bytes([index & 0xFF]) * (64 * 1024)
                        tick = index + 1
                        status = intake.submit(
                            'P', event_id, tick, payload, 10 ** 12, tick)
                        assert status == 'accepted', status
                finally:
                    intake.close()

            disks = {name: DirectoryMedia(root / f'scale-{name}')
                     for name in ORIGINAL}
            catalog, receipt = seal_incident(
                db_path, ['P'], 0, 10 ** 12, disks)
            parsed = ia._parse_catalog(catalog)
            block_count = len(parsed.block_hashes)
            self.assertEqual(block_count, 4096)
            db_path.unlink()
            for suffix in ('-wal', '-shm'):
                sidecar = Path(str(db_path) + suffix)
                if sidecar.exists():
                    sidecar.unlink()

            # Retire C: move its directory aside so the repair mapping cannot
            # address it, and confirm the repair never opens that path.
            retired_path = disks['C'].directory
            hidden_path = root / 'retired-C-hidden'
            os.rename(retired_path, hidden_path)
            self.assertFalse(Path(retired_path).exists())

            repair_media = {
                name: DirectoryMedia(root / f'scale-{name}')
                for name in SURVIVORS
            }
            repair_media[SPARE] = DirectoryMedia(root / 'spare-D')
            slots = {'A': 4096, 'B': 4096, 'D': 4096}

            tracemalloc.start(25)
            try:
                baseline = tracemalloc.get_traced_memory()[0]
                status, layout, layout_receipt = repair_incident(
                    catalog, receipt, repair_media,
                    retired='C', spare='D', slots=slots)
                _current, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            heap_delta = peak - baseline
            self.assertEqual(status, STATUS_OK)
            self.assertLessEqual(
                heap_delta, 8 * 1024 * 1024,
                f'repair heap peak {heap_delta} exceeds 8 MiB')
            self.assertLessEqual(len(layout), 4 * 1024 * 1024)
            self.assertEqual(layout_receipt, hashlib.sha256(layout).hexdigest())

            # Retired medium directory was never recreated.
            self.assertFalse(Path(retired_path).exists())

            # Query side, another process: fresh media objects.  One survivor
            # (B) is offline; the spare D plus A must still verify every block.
            def query_mapping():
                targets = {
                    'A': DirectoryMedia(root / 'scale-A'),
                    'B': _FaultDirectory(
                        DirectoryMedia(root / 'scale-B'), 'down'),
                    'D': DirectoryMedia(root / 'spare-D'),
                }
                return {name: ReadMeter(target)
                        for name, target in targets.items()}

            target_index = 123
            event_id = f'big-{target_index:04d}'
            tick = target_index + 1
            expected = bytes([target_index & 0xFF]) * (64 * 1024)

            # A true narrow query: one row, eight full logical blocks, with one
            # surviving medium completely offline.
            narrow_meters = query_mapping()
            narrow_reader = IncidentArchive(
                catalog, receipt, narrow_meters,
                repair=(layout, layout_receipt))
            status, rows = narrow_reader.query('P', tick, tick)
            self.assertEqual(status, STATUS_OK)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][1], event_id)
            self.assertEqual(rows[0][2], expected)
            self.assertEqual(
                hashlib.sha256(rows[0][2]).hexdigest(),
                hashlib.sha256(expected).hexdigest())
            k = 8  # one 64 KiB row over 8192-byte blocks
            returned = sum(m.bytes_returned for m in narrow_meters.values())
            self.assertLessEqual(returned, 3 * k * BLOCK_SIZE)

            # The full sealed range still verifies all 512 rows under the same
            # B-offline condition.
            full_meters = query_mapping()
            full_reader = IncidentArchive(
                catalog, receipt, full_meters,
                repair=(layout, layout_receipt))
            status, all_rows = full_reader.query('P', 1, 512)
            self.assertEqual(status, STATUS_OK)
            self.assertEqual(len(all_rows), 512)
            full_returned = sum(m.bytes_returned for m in full_meters.values())
            self.assertLessEqual(
                full_returned, 3 * block_count * BLOCK_SIZE)
            print(
                f'repair 512 rows: layout={len(layout)} bytes, '
                f'tracemalloc peak-new={heap_delta} bytes '
                f'({heap_delta / 1024 / 1024:.2f} MiB), '
                f'narrow query K={k} bytes={returned} '
                f'budget={3 * k * BLOCK_SIZE}; '
                f'full-range bytes={full_returned}')


if __name__ == '__main__':
    unittest.main(verbosity=2)
