"""Independent incident archives on three failure-independent media.

``seal_incident`` snapshots the rows of a :class:`MultiPeerIntake` SQLite
database that intersect a sealed tick range, streams their original payloads
through fixed 8192-byte logical blocks in Python ``(peer, event_id)`` order,
and places two verified replicas of every logical block on three media using a
balanced pair cycle.  The returned ``catalog`` is a self-describing,
SHA-256-receipted bytes document; the duty side saves the catalog and the
receipt independently and later opens an :class:`IncidentArchive` against the
same media without the original SQLite database.

Layout and cost guarantees
--------------------------
Let ``N`` be the concatenated payload length and ``M = ceil(N / 8192)`` the
number of logical blocks (``M = 0`` for an empty body).  Block ``i`` is
replicated on the pair of media ``_PAIRS[i % 3]`` where the three media names
are sorted, so every block has its two copies on *different* media and the
copy counts balance to at most ``ceil(2M/3)`` objects per medium.  Because
every object is at most 8192 bytes, each medium writes at most
``ceil(2M/3) * 8192`` bytes and the three media together write ``2N`` bytes,
which is at most ``2M * 8192``.  Any one medium being offline or returning
bad blocks leaves at least one hash-verified replica of every block.

A targeted query for a peer/range only needs the ``K`` distinct logical
blocks touched by its matching non-empty payloads.  Each block is fetched from
its first replica and, only when that copy is missing or fails hash/length
verification, from its second replica: at most two ``get`` calls and at most
``2 * 8192`` returned bytes per block, i.e. at most ``2K * 8192`` bytes
returned to the reader (the acceptance budget is ``3K * 8192``, including
bad bytes and retries).

Offline repair after a medium is retired
----------------------------------------
``repair_incident`` re-establishes single-medium fault tolerance when one of
the three original media has been permanently retired, using only the original
catalog, its independently trusted receipt, the two surviving media and one
spare medium.  Every old replica named by the catalog is re-verified by its
catalog length and SHA-256: an online medium is never assumed to hold a good
copy.  A logical block with no verifiable copy on either survivor is
``unrecoverable`` (and no ``put`` is attempted); blocks that still have two
good copies need no write; each block left with exactly one good copy is
re-replicated once, onto a *different* medium, under per-medium append quotas.
New objects use fresh ``{archive}.r{repair}.b{block}`` keys, so old objects are
never overwritten or deleted and the original catalog is never rewritten.  The
published ``layout`` is a separate receipted bytes document that only locates
verified replicas; an :class:`IncidentArchive` opened with ``repair=`` verifies
both trusted receipts at construction (without reading media) and then
re-validates every recovered block against the original catalog hashes.
"""

import base64
import hashlib
import hmac
import json
import os
import re
import sqlite3
import uuid
from collections.abc import Mapping
from dataclasses import dataclass

from clock_gate import (
    MAX_PAYLOAD_BYTES,
    TICK_LIMIT,
    _check_name,
    _check_tick,
)


BLOCK_SIZE = 8192
MAX_SEAL_ROWS = 512
MAX_CATALOG_BYTES = 2 * 1024 * 1024
MAX_LAYOUT_BYTES = 4 * 1024 * 1024
MAX_MEDIA = 3
CATALOG_FORMAT = 'incident-archive-catalog/v1'
CATALOG_VERSION = 1
LAYOUT_FORMAT = 'incident-archive-layout/v1'
LAYOUT_VERSION = 1
MAX_SLOT_QUOTA = 4096
MAX_KEY_BYTES = 256

STATUS_OK = 'ok'
STATUS_UNAVAILABLE = 'unavailable'
STATUS_UNRECOVERABLE = 'unrecoverable'
STATUS_NO_CAPACITY = 'no_capacity'

_RECEIPT_RE = re.compile(r'^[0-9a-f]{64}$')
_ARCHIVE_ID_RE = re.compile(r'^[0-9a-f]{32}$')
_REPAIR_ID_RE = re.compile(r'^[0-9a-f]{32}$')
# Original sealed objects look like "<32 hex>.b<i>.r<0|1>"; repair objects use
# a distinct "<32 hex>.r<32 hex>.b<i>" shape so they can never collide with an
# existing key.
_OLD_KEY_RE = re.compile(r'^[0-9a-f]{32}\.b(\d+)\.r[01]$')
_NEW_KEY_RE = re.compile(r'^[0-9a-f]{32}\.r[0-9a-f]{32}\.b(\d+)$')

# Balanced cycle of media pairs.  Cycling these pairs over block indices gives
# each medium at most ceil(2M/3) replica objects while keeping the two copies
# of every block on distinct media.
_PAIRS = ((0, 1), (0, 2), (1, 2))


class DirectoryMedia:
    """A file-backed :term:`media` implementation for examples and tests.

    Each ``put`` stores one object as one file inside ``directory``; keys are
    quoted with URL-safe base64 so arbitrary non-empty key strings are safe
    file names.  ``get`` raises :class:`KeyError` for a missing object and
    lets filesystem ``OSError`` propagate for an offline/unreadable medium.
    The directory can be reopened in another process by constructing a new
    ``DirectoryMedia`` over the same path.
    """

    def __init__(self, directory):
        self.directory = os.fspath(directory)
        os.makedirs(self.directory, exist_ok=True)

    @staticmethod
    def _filename(key):
        return base64.urlsafe_b64encode(key.encode('utf-8')).decode('ascii')

    def put(self, key, data):
        if not isinstance(key, str) or not key:
            raise ValueError('media key must be a non-empty string')
        if not isinstance(data, (bytes, bytearray)) or not data:
            raise ValueError('media data must be non-empty bytes')
        if len(data) > BLOCK_SIZE:
            raise ValueError('media object exceeds 8192 bytes')
        path = os.path.join(self.directory, self._filename(key))
        with open(path, 'wb') as handle:
            handle.write(bytes(data))

    def get(self, key):
        path = os.path.join(self.directory, self._filename(key))
        try:
            with open(path, 'rb') as handle:
                return handle.read()
        except FileNotFoundError as exc:
            raise KeyError(key) from exc


@dataclass(frozen=True)
class _Row:
    peer: str
    event_id: str
    earliest: int
    latest: int
    length: int
    offset: int


@dataclass(frozen=True)
class _Catalog:
    archive_id: str
    start: int
    end: int
    peers: tuple
    media: tuple
    block_hashes: tuple
    tail_len: int
    rows: tuple


def _validate_media(media):
    if not isinstance(media, Mapping) or len(media) != MAX_MEDIA:
        raise ValueError('media must map exactly three distinct media names to objects')
    names = []
    for name in media:
        _check_name(name)
        if name in names:
            raise ValueError('media names must be distinct')
        obj = media[name]
        if not callable(getattr(obj, 'put', None)) or not callable(getattr(obj, 'get', None)):
            raise ValueError('each media object must provide put(key, data) and get(key)')
        names.append(name)
    # Sorted order makes the placement cycle independent of dict insertion
    # order; the catalog records the exact ordered names for the reader.
    return tuple(sorted(names))


def _select_seal_rows(db, peer_names, start, end):
    """Return matching metadata rows in Python ``(peer, event_id)`` order.

    Only identity/interval/length columns are read here; payloads are streamed
    one row at a time from the same open snapshot transaction so a 512-row,
    32 MiB incident never becomes a Python body copy.
    """
    placeholders = ','.join('?' for _ in peer_names)
    query = (
        'SELECT peer, event_id, earliest, latest, length(payload) '
        'FROM accepted '
        f'WHERE peer IN ({placeholders}) AND earliest <= ? AND latest >= ?'
    )
    rows = db.execute(query, (*peer_names, end, start)).fetchall()
    rows.sort(key=lambda row: (row[0], row[1]))
    return rows


class _StreamEncoder:
    """Feed raw payload bytes; emit and replicate complete 8192-byte blocks."""

    def __init__(self, media, media_names, archive_id):
        self._media = media
        self._names = media_names
        self._archive_id = archive_id
        self._buffer = bytearray()
        self.block_hashes = []
        self.total_bytes = 0

    def feed(self, data):
        self.total_bytes += len(data)
        pos = 0
        size = len(data)
        while pos < size:
            room = BLOCK_SIZE - len(self._buffer)
            take = room if room < size - pos else size - pos
            self._buffer.extend(data[pos:pos + take])
            pos += take
            if len(self._buffer) == BLOCK_SIZE:
                self._flush_block()

    def _key(self, block_index, slot):
        return f'{self._archive_id}.b{block_index}.r{slot}'

    def _flush_block(self):
        index = len(self.block_hashes)
        block = bytes(self._buffer)
        self.block_hashes.append(hashlib.sha256(block).hexdigest())
        first, second = _PAIRS[index % len(_PAIRS)]
        # The same immutable block bytes go to both replicas; each put is a
        # separate object under a fresh key on its own medium.
        self._media[self._names[first]].put(self._key(index, 0), block)
        self._media[self._names[second]].put(self._key(index, 1), block)
        self._buffer.clear()

    def finish(self):
        if self._buffer:
            self._flush_block()
        return tuple(self.block_hashes), self.total_bytes


def seal_incident(path, peers, start, end, media):
    """Seal all intersecting rows of the listed peers onto three media.

    Returns ``(catalog, receipt)`` where ``catalog`` is the independent
    <= 2 MiB bytes directory and ``receipt`` is its lowercase SHA-256 hex
    digest.  All media writes finish before the return; a failing ``put``
    raises :class:`OSError` and the caller may discard this media set and
    retry with a fresh one.  Any invalid argument or the 512-row cap raises
    :class:`ValueError`.
    """
    if isinstance(peers, (str, bytes)):
        raise ValueError('peers must be a sequence of distinct peer names')
    try:
        peer_names = list(peers)
    except TypeError as exc:
        raise ValueError('peers must be a sequence of distinct peer names') from exc
    if not 1 <= len(peer_names) <= 16:
        raise ValueError('peers must contain 1..16 distinct names')
    seen = set()
    for name in peer_names:
        _check_name(name)
        if name in seen:
            raise ValueError('peer names must be distinct')
        seen.add(name)

    start = _check_tick(start, 'start')
    end = _check_tick(end, 'end')
    if start > end:
        raise ValueError('start must not exceed end')

    media_names = _validate_media(media)

    archive_id = uuid.uuid4().hex
    db = sqlite3.connect(os.fspath(path))
    db.execute('PRAGMA busy_timeout = 5000')
    # Explicit transaction in autocommit mode: the first SELECT fixes one
    # committed snapshot for every later statement, including the per-row
    # payload reads that happen while media writes are in progress.  A
    # concurrent commit (WAL) therefore cannot enter this seal's view.
    db.isolation_level = None
    db.execute('BEGIN')
    encoder = _StreamEncoder(media, media_names, archive_id)
    catalog_rows = []
    try:
        matched = _select_seal_rows(db, peer_names, start, end)
        if len(matched) > MAX_SEAL_ROWS:
            raise ValueError(
                f'seal scope contains {len(matched)} rows; at most {MAX_SEAL_ROWS} may be sealed')

        peer_index = {name: index for index, name in enumerate(peer_names)}
        for peer, event_id, earliest, latest, payload_length in matched:
            if isinstance(payload_length, bool) or not isinstance(payload_length, int):
                raise ValueError('invalid payload length in source database')
            if payload_length < 0 or payload_length > MAX_PAYLOAD_BYTES:
                raise ValueError('sealed payload exceeds the 64 KiB limit')
            row = db.execute(
                'SELECT payload FROM accepted WHERE peer = ? AND event_id = ?',
                (peer, event_id)).fetchone()
            if row is None:  # pragma: no cover - inside the fixed snapshot
                raise RuntimeError('seal row disappeared from the snapshot')
            payload = row[0]
            if not isinstance(payload, (bytes, bytearray)):
                raise ValueError('source payload is not a BLOB')
            payload = bytes(payload)
            if len(payload) != payload_length:
                raise ValueError('source payload length mismatch')

            offset = encoder.total_bytes
            catalog_rows.append([
                peer_index[peer], event_id,
                int(earliest), int(latest),
                len(payload), offset,
            ])
            # Stream the payload straight into the bounded block accumulator;
            # the 64 KiB row bytes are released before the next row.
            encoder.feed(payload)

        block_hashes, total_bytes = encoder.finish()
        db.execute('COMMIT')
    except BaseException:
        try:
            db.execute('ROLLBACK')
        except sqlite3.Error:
            pass
        raise
    finally:
        db.close()

    block_count = len(block_hashes)
    if total_bytes == 0:
        tail_len = 0
    else:
        tail_len = total_bytes - (block_count - 1) * BLOCK_SIZE
        if not 1 <= tail_len <= BLOCK_SIZE:
            raise ValueError('internal block segmentation error')

    catalog = {
        'format': CATALOG_FORMAT,
        'version': CATALOG_VERSION,
        'id': archive_id,
        'start': start,
        'end': end,
        'peers': list(peer_names),
        'media': list(media_names),
        'tail_len': tail_len,
        'blocks': list(block_hashes),
        'rows': catalog_rows,
    }
    catalog_bytes = json.dumps(
        catalog, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    if len(catalog_bytes) > MAX_CATALOG_BYTES:
        raise ValueError('catalog exceeds the 2 MiB limit')

    receipt = hashlib.sha256(catalog_bytes).hexdigest()
    return catalog_bytes, receipt


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _parse_catalog(catalog_bytes):
    """Parse and strictly validate a sealed catalog.  Raises ValueError."""
    try:
        obj = json.loads(catalog_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError('catalog is not valid UTF-8 JSON') from exc
    if not isinstance(obj, dict):
        raise ValueError('catalog must be a JSON object')

    def need(key, kind):
        if key not in obj:
            raise ValueError(f'catalog missing field {key!r}')
        value = obj[key]
        if not isinstance(value, kind):
            raise ValueError(f'catalog field {key!r} has the wrong type')
        return value

    if obj.get('format') != CATALOG_FORMAT:
        raise ValueError('unknown catalog format')
    if obj.get('version') != CATALOG_VERSION:
        raise ValueError('unsupported catalog version')

    archive_id = need('id', str)
    if not _ARCHIVE_ID_RE.fullmatch(archive_id):
        raise ValueError('catalog archive id is invalid')

    start = need('start', int)
    end = need('end', int)
    if isinstance(start, bool) or isinstance(end, bool):
        raise ValueError('catalog range ticks must be integers')
    if not (0 <= start <= TICK_LIMIT and 0 <= end <= TICK_LIMIT and start <= end):
        raise ValueError('catalog seal range is invalid')

    peers_raw = need('peers', list)
    if not 1 <= len(peers_raw) <= 16:
        raise ValueError('catalog peer list must contain 1..16 names')
    peers = []
    peer_seen = set()
    for name in peers_raw:
        try:
            _check_name(name)
        except ValueError as exc:
            raise ValueError('catalog contains an invalid peer name') from exc
        if name in peer_seen:
            raise ValueError('catalog peer names must be distinct')
        peer_seen.add(name)
        peers.append(name)
    peers = tuple(peers)

    media_raw = need('media', list)
    if len(media_raw) != MAX_MEDIA:
        raise ValueError('catalog must name exactly three media')
    media_names = []
    media_seen = set()
    for name in media_raw:
        try:
            _check_name(name)
        except ValueError as exc:
            raise ValueError('catalog contains an invalid media name') from exc
        if name in media_seen:
            raise ValueError('catalog media names must be distinct')
        media_seen.add(name)
        media_names.append(name)
    media_names = tuple(media_names)

    block_hashes_raw = need('blocks', list)
    block_hashes = []
    for digest in block_hashes_raw:
        if not isinstance(digest, str) or not _RECEIPT_RE.fullmatch(digest):
            raise ValueError('catalog block digest is invalid')
        block_hashes.append(digest)
    block_hashes = tuple(block_hashes)

    tail_len = need('tail_len', int)
    if isinstance(tail_len, bool) or not 0 <= tail_len <= BLOCK_SIZE:
        raise ValueError('catalog tail length is invalid')

    rows_raw = need('rows', list)
    if len(rows_raw) > MAX_SEAL_ROWS:
        raise ValueError('catalog declares more than 512 rows')

    rows = []
    cumulative = 0
    previous_key = None
    for record in rows_raw:
        if not isinstance(record, list) or len(record) != 6:
            raise ValueError('catalog row record must be a 6-field array')
        peer_index, event_id, earliest, latest, length, offset = record
        if not _is_int(peer_index) or not 0 <= peer_index < len(peers):
            raise ValueError('catalog row peer index is invalid')
        try:
            _check_name(event_id)
        except ValueError as exc:
            raise ValueError('catalog row event id is invalid') from exc
        if not all(_is_int(v) for v in (earliest, latest, length, offset)):
            raise ValueError('catalog row numeric fields must be integers')
        if not (0 <= earliest <= TICK_LIMIT and 0 <= latest <= TICK_LIMIT
                and earliest <= latest):
            raise ValueError('catalog row endpoints are invalid')
        if not 0 <= length <= MAX_PAYLOAD_BYTES:
            raise ValueError('catalog row payload length is invalid')
        if offset != cumulative:
            raise ValueError('catalog row offsets are not contiguous')
        # The logical stream is defined over Python (peer, event_id) order;
        # catalog rows must list exactly that order.
        order_key = (peers[peer_index], event_id)
        if previous_key is not None and order_key < previous_key:
            raise ValueError('catalog rows are not in (peer, event_id) order')
        previous_key = order_key
        # Every catalog row must actually intersect the sealed range.
        if earliest > end or latest < start:
            raise ValueError('catalog row lies outside the sealed range')
        rows.append(_Row(peers[peer_index], event_id, earliest, latest,
                         length, offset))
        cumulative += length

    if cumulative == 0:
        if block_hashes or tail_len != 0:
            raise ValueError('catalog body is empty but block metadata is present')
    else:
        expected_blocks = (cumulative + BLOCK_SIZE - 1) // BLOCK_SIZE
        if len(block_hashes) != expected_blocks:
            raise ValueError('catalog block count does not match body length')
        expected_tail = cumulative - (expected_blocks - 1) * BLOCK_SIZE
        if tail_len != expected_tail:
            raise ValueError('catalog tail length does not match body length')

    return _Catalog(
        archive_id=archive_id, start=start, end=end, peers=peers,
        media=media_names, block_hashes=block_hashes, tail_len=tail_len,
        rows=tuple(rows),
    )


def _verify_receipt(document, receipt):
    """Check an independently trusted SHA-256 receipt against ``document``.

    Accepts the digest as a 64-char lowercase hex string, 64 ASCII hex bytes
    or 32 raw digest bytes.  Raises ``ValueError`` on any mismatch or bad
    shape; constant-time comparison keeps the trusted digest from leaking.
    """
    digest_hex = hashlib.sha256(document).hexdigest()
    digest_raw = bytes.fromhex(digest_hex)
    if isinstance(receipt, (bytes, bytearray)):
        receipt_bytes = bytes(receipt)
        if len(receipt_bytes) == 32:
            if not hmac.compare_digest(digest_raw, receipt_bytes):
                raise ValueError('receipt does not match the trusted digest')
            return
        if len(receipt_bytes) == 64:
            try:
                receipt_text = receipt_bytes.decode('ascii')
            except UnicodeDecodeError as exc:
                raise ValueError(
                    'receipt must be a lowercase SHA-256 hex digest') from exc
            if (not _RECEIPT_RE.fullmatch(receipt_text)
                    or not hmac.compare_digest(digest_hex, receipt_text)):
                raise ValueError('receipt does not match the trusted digest')
            return
        raise ValueError('receipt must be a lowercase SHA-256 hex digest')
    if isinstance(receipt, str):
        if (not _RECEIPT_RE.fullmatch(receipt)
                or not hmac.compare_digest(digest_hex, receipt)):
            raise ValueError('receipt does not match the trusted digest')
        return
    raise ValueError('receipt must be a lowercase SHA-256 hex digest')


@dataclass(frozen=True)
class _Layout:
    repair_id: str
    archive_id: str
    catalog_receipt: str
    media: tuple
    repaired: tuple
    blocks: tuple


def _parse_layout(layout_bytes, catalog, active_names, expected_catalog_receipt):
    """Strictly validate a repair layout against the parsed original catalog.

    ``catalog`` is an already parsed, already receipt-verified ``_Catalog`` and
    ``active_names`` is the ordered tuple of currently valid media names.  The
    layout may only locate objects on those media, must be bound to this exact
    archive and catalog receipt, and every referenced old replica must be one
    the catalog itself names.  No medium is read here.
    """
    if not isinstance(layout_bytes, bytes):
        raise ValueError('repair layout must be bytes')
    if len(layout_bytes) > MAX_LAYOUT_BYTES:
        raise ValueError('repair layout exceeds the 4 MiB limit')
    try:
        obj = json.loads(layout_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError('repair layout is not valid UTF-8 JSON') from exc
    if not isinstance(obj, dict):
        raise ValueError('repair layout must be a JSON object')
    if obj.get('format') != LAYOUT_FORMAT:
        raise ValueError('unknown repair layout format')
    if obj.get('version') != LAYOUT_VERSION:
        raise ValueError('unsupported repair layout version')

    repair_id = obj.get('repair')
    if not isinstance(repair_id, str) or not _REPAIR_ID_RE.fullmatch(repair_id):
        raise ValueError('repair layout repair id is invalid')
    archive_id = obj.get('archive')
    if not isinstance(archive_id, str) or archive_id != catalog.archive_id:
        raise ValueError('repair layout is bound to a different archive')
    catalog_receipt = obj.get('catalog_receipt')
    if (not isinstance(catalog_receipt, str)
            or not _RECEIPT_RE.fullmatch(catalog_receipt)
            or not hmac.compare_digest(catalog_receipt, expected_catalog_receipt)):
        raise ValueError('repair layout catalog binding is invalid')

    media_raw = obj.get('media')
    if not isinstance(media_raw, list) or len(media_raw) != MAX_MEDIA:
        raise ValueError('repair layout must name exactly three media')
    media_names = []
    seen = set()
    for name in media_raw:
        try:
            _check_name(name)
        except ValueError as exc:
            raise ValueError('repair layout contains an invalid media name') from exc
        if name in seen:
            raise ValueError('repair layout media names must be distinct')
        seen.add(name)
        media_names.append(name)
    media_names = tuple(media_names)
    if media_names != tuple(active_names):
        raise ValueError('repair layout media set does not match the valid media')
    media_index = {name: index for index, name in enumerate(media_names)}

    blocks_raw = obj.get('blocks')
    if not isinstance(blocks_raw, list) or len(blocks_raw) != len(catalog.block_hashes):
        raise ValueError('repair layout block count does not match the catalog')

    repaired_raw = obj.get('repaired')
    if not isinstance(repaired_raw, list) or any(
            not _is_int(value) or not 0 <= value < len(blocks_raw)
            for value in repaired_raw):
        raise ValueError('repair layout repaired-block list is invalid')
    if len(set(repaired_raw)) != len(repaired_raw):
        raise ValueError('repair layout repaired-block list has duplicates')

    blocks = []
    for block_index, record in enumerate(blocks_raw):
        if not isinstance(record, dict) or len(record) != 2:
            raise ValueError('repair layout block record must be a 2-field object')
        locations = record.get('locs')
        if record.get('block') != block_index or not isinstance(locations, list):
            raise ValueError('repair layout block records are mis-ordered')
        if len(locations) != 2:
            raise ValueError('every repair block must declare two locations')
        parsed_locations = []
        loc_media = set()
        for location in locations:
            if (not isinstance(location, list) or len(location) != 2
                    or not all(isinstance(part, str) for part in location)):
                raise ValueError('repair layout location must be two strings')
            name, key = location
            if name not in media_index:
                raise ValueError('repair layout references an invalid medium')
            if not key or len(key.encode('utf-8')) > MAX_KEY_BYTES:
                raise ValueError('repair layout object key is invalid')
            old_match = _OLD_KEY_RE.fullmatch(key)
            new_match = _NEW_KEY_RE.fullmatch(key)
            if old_match is not None:
                # An old-style object must be exactly the catalog replica it
                # claims to be, and its medium must be one of the catalog pair.
                if int(old_match.group(1)) != block_index:
                    raise ValueError('repair layout old key targets another block')
                first, second = _PAIRS[block_index % len(_PAIRS)]
                allowed = {catalog.media[first], catalog.media[second]}
                if name not in allowed:
                    raise ValueError('repair layout old replica is not a catalog copy')
                expected_key = f'{catalog.archive_id}.b{block_index}.r'
                if not key.startswith(expected_key):
                    raise ValueError('repair layout old key belongs to another archive')
            elif new_match is not None:
                if int(new_match.group(1)) != block_index:
                    raise ValueError('repair layout new key targets another block')
                expected_prefix = f'{catalog.archive_id}.r{repair_id}.b'
                if not key.startswith(expected_prefix):
                    raise ValueError('repair layout new key belongs to another repair')
            else:
                raise ValueError('repair layout object key has an unknown shape')
            if name in loc_media:
                raise ValueError('the two replicas of a block must use distinct media')
            loc_media.add(name)
            parsed_locations.append((name, key))
        blocks.append(tuple(parsed_locations))

    return _Layout(
        repair_id=repair_id, archive_id=archive_id,
        catalog_receipt=catalog_receipt, media=media_names,
        repaired=tuple(repaired_raw), blocks=tuple(blocks),
    )


def _repair_scan_block(media, survivor_names, catalog, block_index):
    """Verify the catalog-named old replicas of one block on survivor media.

    Returns ``(good, bad)`` where ``good`` is a tuple of media names holding a
    length/hash-verified replica and ``bad`` names the survivor copies that are
    missing, unreadable or corrupt.  Only objects the catalog itself points at
    are ever read; nothing here writes.
    """
    expected_digest = catalog.block_hashes[block_index]
    expected_length = (catalog.tail_len if block_index == len(catalog.block_hashes) - 1
                       else BLOCK_SIZE)
    first, second = _PAIRS[block_index % len(_PAIRS)]
    catalog_locations = (
        (catalog.media[first], f'{catalog.archive_id}.b{block_index}.r0'),
        (catalog.media[second], f'{catalog.archive_id}.b{block_index}.r1'),
    )
    good = []
    bad = []
    for name, key in catalog_locations:
        if name not in survivor_names:
            # This copy lived on the retired medium; it is not a readable
            # survivor and the retired name is never looked up in ``media``.
            continue
        try:
            data = media[name].get(key)
        except (OSError, KeyError):
            bad.append(name)
            continue
        if not isinstance(data, (bytes, bytearray)):
            bad.append(name)
            continue
        data = bytes(data)
        if (len(data) != expected_length
                or hashlib.sha256(data).hexdigest() != expected_digest):
            bad.append(name)
        else:
            good.append(name)
    return tuple(good), tuple(bad)


def repair_incident(catalog, receipt, media, *, retired, spare, slots):
    """Offline repair that restores single-medium fault tolerance.

    Returns one of:

    * ``('ok', layout, layout_receipt)`` after every required append has
      succeeded and been verified against the original catalog;
    * ``('unrecoverable', None, None)`` when some logical block has no
      verifiable original replica on either surviving medium;
    * ``('no_capacity', None, None)`` when the per-medium append quotas cannot
      hold a valid re-replication plan.

    The two failure statuses never call ``put``.  Invalid arguments raise
    ``ValueError`` before any media access; a media ``put`` failure propagates
    ``OSError`` and no layout/receipt is delivered (already written new keys
    stay behind as unpublished orphans and a retry uses a fresh repair id).
    """
    if isinstance(catalog, bytearray):
        catalog = bytes(catalog)
    if not isinstance(catalog, bytes) or len(catalog) > MAX_CATALOG_BYTES:
        raise ValueError('catalog must be bytes no larger than 2 MiB')
    # Trust the original catalog through its independent receipt before any
    # medium is touched.
    _verify_receipt(catalog, receipt)
    parsed = _parse_catalog(catalog)
    catalog_receipt = hashlib.sha256(catalog).hexdigest()

    try:
        _check_name(retired)
        _check_name(spare)
    except ValueError as exc:
        raise ValueError('retired/spare media name is invalid') from exc
    if retired == spare:
        raise ValueError('spare must be a different medium from retired')
    if retired not in parsed.media:
        raise ValueError('retired must name one of the catalog media')
    if spare in parsed.media:
        raise ValueError('spare must not be one of the original catalog media')

    if not isinstance(slots, Mapping):
        raise ValueError('slots must map media names to append quotas')
    for name, quota in slots.items():
        if not isinstance(name, str) or not (
                _is_int(quota) and 0 <= quota <= MAX_SLOT_QUOTA):
            raise ValueError('each slot quota must be an int in [0, 4096]')

    survivors = tuple(name for name in parsed.media if name != retired)
    active_names = tuple(sorted((survivors[0], survivors[1], spare)))
    expected_names = set(active_names)
    if set(slots) != expected_names:
        raise ValueError('slots must provide one quota for each of the three valid media')
    if not isinstance(media, Mapping) or set(media) != expected_names:
        raise ValueError(
            'media must map exactly the two survivors and the spare by name')
    for name in active_names:
        obj = media[name]
        if not callable(getattr(obj, 'put', None)) or not callable(getattr(obj, 'get', None)):
            raise ValueError('each media object must provide put(key, data) and get(key)')
    quotas = {name: slots[name] for name in active_names}

    block_count = len(parsed.block_hashes)
    if block_count == 0:
        # A valid empty archive needs no objects and no quota: publish a
        # zero-block layout bound to the same catalog so the repaired reader
        # has the same trusted entry points.
        repair_id = uuid.uuid4().hex
        return _publish_layout(parsed, catalog_receipt, repair_id,
                               active_names, (), ())

    # Phase 1: verify every catalog-named survivor replica.  State per block is
    # three small ints plus, for single-copy blocks, the one good medium name;
    # block bytes are released as soon as their hash is checked, so a 4096-block
    # incident never accumulates its body on the Python heap.
    good01 = bytearray(block_count)       # bit0/bit1 -> survivor index holds a good copy
    needs_repair = []                     # block indices with exactly one good copy
    survivor_index = {name: index for index, name in enumerate(survivors)}
    for block_index in range(block_count):
        good, _bad = _repair_scan_block(media, survivors, parsed, block_index)
        if not good:
            return STATUS_UNRECOVERABLE, None, None
        flags = 0
        for name in good:
            flags |= 1 << survivor_index[name]
        good01[block_index] = flags
        if len(good) == 1:
            needs_repair.append(block_index)

    # Phase 2: plan one additional replica per single-copy block.  The new copy
    # may land on either of the two *other* active media (never the medium that
    # already holds the good copy).  Filling the other survivor first and only
    # then the spare is optimal: it minimizes spare usage, so a plan rejected
    # here cannot be made feasible by any other assignment.
    used = {name: 0 for name in active_names}
    assignment = {}
    for block_index in needs_repair:
        flags = good01[block_index]
        good_survivor = survivors[0] if flags & 1 else survivors[1]
        other_survivor = survivors[1] if flags & 1 else survivors[0]
        if used[other_survivor] < quotas[other_survivor]:
            target = other_survivor
        elif used[spare] < quotas[spare]:
            target = spare
        else:
            # No put has happened yet in this call: the capacity refusal is
            # delivered with untouched media.
            return STATUS_NO_CAPACITY, None, None
        used[target] += 1
        assignment[block_index] = target

    # Phase 3: re-read each sole good copy, re-verify it against the catalog
    # and append one fresh-key object on the assigned medium.  Read state is
    # contractually stable within one repair, but the extra check guarantees a
    # published object is itself catalog-verified; a write failure raises
    # OSError and no layout or receipt is returned.
    repair_id = uuid.uuid4().hex
    for block_index in needs_repair:
        good_survivor = survivors[0] if good01[block_index] & 1 else survivors[1]
        target = assignment[block_index]
        expected_digest = parsed.block_hashes[block_index]
        expected_length = (parsed.tail_len
                           if block_index == block_count - 1 else BLOCK_SIZE)
        source_key = f'{parsed.archive_id}.b{block_index}.r'
        # Recover the exact catalog replica key (r0/r1) for the good medium.
        first, second = _PAIRS[block_index % len(_PAIRS)]
        if parsed.media[first] == good_survivor:
            source_key += '0'
        else:
            source_key += '1'
        data = media[good_survivor].get(source_key)
        if (not isinstance(data, (bytes, bytearray))
                or len(bytes(data)) != expected_length
                or hashlib.sha256(bytes(data)).hexdigest() != expected_digest):
            raise OSError('repair source replica failed re-verification')
        data = bytes(data)
        new_key = f'{parsed.archive_id}.r{repair_id}.b{block_index}'
        media[target].put(new_key, data)

    # Phase 4: assemble the layout purely from verified locations.  Two-copy
    # blocks keep their catalog replicas; repaired blocks keep their good old
    # replica plus the freshly appended one.
    layout_blocks = []
    for block_index in range(block_count):
        flags = good01[block_index]
        locations = []
        first, second = _PAIRS[block_index % len(_PAIRS)]
        catalog_pair = (
            (parsed.media[first], f'{parsed.archive_id}.b{block_index}.r0'),
            (parsed.media[second], f'{parsed.archive_id}.b{block_index}.r1'),
        )
        if flags == 0b11:
            for name, key in catalog_pair:
                if name in survivor_index:
                    locations.append([name, key])
        else:
            good_survivor = survivors[0] if flags & 1 else survivors[1]
            for name, key in catalog_pair:
                if name == good_survivor:
                    locations.append([name, key])
                    break
            locations.append([
                assignment[block_index],
                f'{parsed.archive_id}.r{repair_id}.b{block_index}',
            ])
        layout_blocks.append({'block': block_index, 'locs': locations})

    return _publish_layout(parsed, catalog_receipt, repair_id,
                           active_names, tuple(needs_repair),
                           tuple(layout_blocks))


def _publish_layout(parsed, catalog_receipt, repair_id, active_names,
                    repaired_blocks, layout_blocks):
    """Serialize, bound and receipt the repair layout."""
    layout = {
        'format': LAYOUT_FORMAT,
        'version': LAYOUT_VERSION,
        'repair': repair_id,
        'archive': parsed.archive_id,
        'catalog_receipt': catalog_receipt,
        'media': list(active_names),
        'repaired': list(repaired_blocks),
        'blocks': list(layout_blocks),
    }
    layout_bytes = json.dumps(
        layout, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    if len(layout_bytes) > MAX_LAYOUT_BYTES:
        raise ValueError('repair layout exceeds the 4 MiB limit')
    layout_receipt = hashlib.sha256(layout_bytes).hexdigest()
    return STATUS_OK, layout_bytes, layout_receipt


class IncidentArchive:
    """Read evidence from a receipted catalog plus the three sealed media.

    Construction verifies ``catalog`` against the independently trusted
    ``receipt`` and parses the catalog; it never reads a medium.  :meth:`query`
    validates the peer/range against the catalog before any media access and
    returns ``('ok', rows)`` only when every requested payload is
    hash-verified, otherwise ``('unavailable', ())``.
    """

    def __init__(self, catalog, receipt, media, *, repair=None):
        if isinstance(catalog, bytearray):
            catalog = bytes(catalog)
        if not isinstance(catalog, bytes):
            raise ValueError('catalog must be bytes')
        if len(catalog) > MAX_CATALOG_BYTES:
            raise ValueError('catalog exceeds the 2 MiB limit')

        # Trust the original catalog through its independent receipt.
        _verify_receipt(catalog, receipt)

        # Parsing is strict; any inconsistency is a ValueError and no media is
        # touched by the constructor.
        self._catalog = _parse_catalog(catalog)
        self._media = media
        self._layout = None

        if repair is not None:
            if (not isinstance(repair, tuple) or len(repair) != 2
                    or not isinstance(repair[0], (bytes, bytearray))):
                raise ValueError('repair must be a (layout, layout_receipt) tuple')
            layout_bytes, layout_receipt = repair
            layout_bytes = bytes(layout_bytes)

            # The repaired reader maps exactly the two surviving catalog media
            # and one spare; the retired catalog name must never be present, so
            # a query cannot be routed onto it.
            if not isinstance(media, Mapping) or len(media) != MAX_MEDIA:
                raise ValueError(
                    'media must map exactly three distinct media names to objects')
            media_seen = set()
            for name in media:
                _check_name(name)
                if name in media_seen:
                    raise ValueError('media names must be distinct')
                media_seen.add(name)
                obj = media[name]
                if (not callable(getattr(obj, 'put', None))
                        or not callable(getattr(obj, 'get', None))):
                    raise ValueError(
                        'each media object must provide put(key, data) and get(key)')
            media_names = tuple(sorted(media_seen))
            catalog_names = set(self._catalog.media)
            survivors = media_seen & catalog_names
            spares = media_seen - catalog_names
            if len(survivors) != MAX_MEDIA - 1 or len(spares) != 1:
                raise ValueError(
                    'repair media must be the two catalog survivors plus one spare')

            # The layout carries its own independently trusted receipt; parse
            # it strictly and bind it to this catalog and this media set.  No
            # medium is read by the constructor.
            _verify_receipt(layout_bytes, layout_receipt)
            self._layout = _parse_layout(
                layout_bytes, self._catalog, media_names,
                hashlib.sha256(catalog).hexdigest())

    # ------------------------------------------------------------------ public

    def query(self, peer, start, end):
        """Return ``(status, rows)`` for one peer over a closed sub-range."""
        try:
            _check_name(peer)
        except ValueError as exc:
            raise ValueError('query peer name is invalid') from exc
        catalog = self._catalog
        if peer not in catalog.peers:
            raise ValueError('query peer is not part of the sealed scope')

        start = _check_tick(start, 'start')
        end = _check_tick(end, 'end')
        if start > end:
            raise ValueError('start must not exceed end')
        if start < catalog.start or end > catalog.end:
            raise ValueError('query interval must lie within the sealed range')

        matching = [
            row for row in catalog.rows
            if row.peer == peer and row.earliest <= end and row.latest >= start
        ]
        if not matching:
            # The trusted catalog proves there is no matching evidence; no
            # medium byte may be read.
            return STATUS_OK, ()

        needed_blocks = set()
        for row in matching:
            if row.length == 0:
                continue
            first = row.offset // BLOCK_SIZE
            last = (row.offset + row.length - 1) // BLOCK_SIZE
            needed_blocks.update(range(first, last + 1))

        if not needed_blocks:
            # Every matching row carries a zero-byte payload; its bytes are
            # trivially verified and the read budget for K == 0 is zero.
            return STATUS_OK, tuple(
                (row.peer, row.event_id, b'', row.earliest, row.latest)
                for row in sorted(matching, key=lambda item: item.event_id)
            )

        blocks = {}
        for block_index in sorted(needed_blocks):
            data = self._read_verified_block(block_index)
            if data is None:
                # One unverifiable block means at least one requested row can
                # not be proven; never hand back a suspected partial result.
                return STATUS_UNAVAILABLE, ()
            blocks[block_index] = data

        result = []
        for row in sorted(matching, key=lambda item: item.event_id):
            payload = self._slice_row(row, blocks)
            result.append((row.peer, row.event_id, payload,
                           row.earliest, row.latest))
        return STATUS_OK, tuple(result)

    # ------------------------------------------------------------- internals

    def _replica_locations(self, block_index):
        if self._layout is not None:
            # The repair layout names only verified locations on currently
            # valid media; the retired medium can never appear here.  The
            # freshly appended replica is listed first so healthy reads cost
            # one get, but every returned object is still checked against the
            # original catalog hash below.
            return tuple(self._layout.blocks[block_index])
        first, second = _PAIRS[block_index % len(_PAIRS)]
        archive_id = self._catalog.archive_id
        names = self._catalog.media
        return (
            (names[first], f'{archive_id}.b{block_index}.r0'),
            (names[second], f'{archive_id}.b{block_index}.r1'),
        )

    def _read_verified_block(self, block_index):
        expected_digest = self._catalog.block_hashes[block_index]
        if block_index == len(self._catalog.block_hashes) - 1:
            expected_length = self._catalog.tail_len
        else:
            expected_length = BLOCK_SIZE

        for media_name, key in self._replica_locations(block_index):
            try:
                medium = self._media[media_name]
                data = medium.get(key)
            except (OSError, KeyError):
                # Offline medium or a missing object: try the independent copy.
                continue
            if not isinstance(data, (bytes, bytearray)):
                continue
            data = bytes(data)
            if len(data) != expected_length or len(data) > BLOCK_SIZE:
                continue
            if hashlib.sha256(data).hexdigest() != expected_digest:
                # Bad block (arbitrary corrupt bytes): fall back to the other
                # replica.  Both attempts are bounded to this one block.
                continue
            return data
        return None

    @staticmethod
    def _slice_row(row, blocks):
        pieces = []
        position = row.offset
        end_position = row.offset + row.length
        while position < end_position:
            block_index = position // BLOCK_SIZE
            inside = position - block_index * BLOCK_SIZE
            take = min(end_position - position, BLOCK_SIZE - inside)
            pieces.append(blocks[block_index][inside:inside + take])
            position += take
        return b''.join(pieces)
