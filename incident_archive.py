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
MAX_MEDIA = 3
CATALOG_FORMAT = 'incident-archive-catalog/v1'
CATALOG_VERSION = 1

STATUS_OK = 'ok'
STATUS_UNAVAILABLE = 'unavailable'

_RECEIPT_RE = re.compile(r'^[0-9a-f]{64}$')
_ARCHIVE_ID_RE = re.compile(r'^[0-9a-f]{32}$')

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


class IncidentArchive:
    """Read evidence from a receipted catalog plus the three sealed media.

    Construction verifies ``catalog`` against the independently trusted
    ``receipt`` and parses the catalog; it never reads a medium.  :meth:`query`
    validates the peer/range against the catalog before any media access and
    returns ``('ok', rows)`` only when every requested payload is
    hash-verified, otherwise ``('unavailable', ())``.
    """

    def __init__(self, catalog, receipt, media):
        if isinstance(catalog, bytearray):
            catalog = bytes(catalog)
        if not isinstance(catalog, bytes):
            raise ValueError('catalog must be bytes')
        if len(catalog) > MAX_CATALOG_BYTES:
            raise ValueError('catalog exceeds the 2 MiB limit')

        digest_hex = hashlib.sha256(catalog).hexdigest()
        digest_raw = bytes.fromhex(digest_hex)
        if isinstance(receipt, (bytes, bytearray)):
            receipt_bytes = bytes(receipt)
            if len(receipt_bytes) == 32:
                if not hmac.compare_digest(digest_raw, receipt_bytes):
                    raise ValueError('catalog receipt does not match the trusted receipt')
            elif len(receipt_bytes) == 64:
                try:
                    receipt_text = receipt_bytes.decode('ascii')
                except UnicodeDecodeError as exc:
                    raise ValueError(
                        'receipt must be a lowercase SHA-256 hex digest') from exc
                if (not _RECEIPT_RE.fullmatch(receipt_text)
                        or not hmac.compare_digest(digest_hex, receipt_text)):
                    raise ValueError('catalog receipt does not match the trusted receipt')
            else:
                raise ValueError('receipt must be a lowercase SHA-256 hex digest')
        elif isinstance(receipt, str):
            if (not _RECEIPT_RE.fullmatch(receipt)
                    or not hmac.compare_digest(digest_hex, receipt)):
                raise ValueError('catalog receipt does not match the trusted receipt')
        else:
            raise ValueError('receipt must be a lowercase SHA-256 hex digest')

        # Parsing is strict; any inconsistency is a ValueError and no media is
        # touched by the constructor.
        self._catalog = _parse_catalog(catalog)
        self._media = media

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
