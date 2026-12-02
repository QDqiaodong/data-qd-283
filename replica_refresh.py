"""Resumable, independently activated SQLite mirror refresh.

The inspection fleet used to read the live intake database directly.  This
module replaces that with a separate SQLite *mirror*:

* :class:`ReplicaSource` drives one refresh of an existing WAL-mode
  ``MultiPeerIntake`` database (its ``accepted`` table).  Rows are streamed in
  Python ``(peer, event_id)`` order as *prefetch material* as early as the
  first ``pull`` -- the pages do not promise a single commit view.
* Once the prefetch scan is exhausted, :meth:`ReplicaSource.freeze` fixes the
  complete committed view of ``accepted`` at that instant and returns the
  ``fence`` string.  Everything after the freeze is reconciled against that
  fixed snapshot: rows prefetched with identical bytes/intervals are never
  resent, stale prefetched rows get a ``put`` correction, prefetched rows that
  disappeared get a ``delete`` correction and keys that only appeared before
  the scan cursor are delivered as ``put`` corrections.  A final empty page
  carries the fence.
* :class:`ReplicaTarget` persists every received page together with its
  progress in its own database (it never opens the source path).  Ordinary
  pages only build the per-refresh staging copy; the already activated
  version keeps serving ``read_replica``.  Receiving the ordered final page
  switches the readable replica to the complete new staging copy in one
  transaction, so a lost final receipt cannot roll the read version back or
  switch twice.
* :func:`read_replica` is a third independent connection entry point returning
  ``None`` before any activation or ``(refresh_id, fence, rows)`` with the
  original ``records()`` row tuples sorted by Python ``(peer, event_id)``.

Protocol rules implemented here:

* ``pull(limit)`` accepts only a non-bool integer in ``[1, 16]``.  Pages are
  ``(refresh_id, page_no, changes, fence)`` with ``page_no`` starting at 1 and
  contiguous; ordinary pages carry ``fence=None`` and a non-empty tuple of at
  most ``limit`` changes; the final page has empty ``changes`` and the fence.
* The source has at most one page unacknowledged.  Re-pulling that page with
  the original ``limit`` returns the byte-identical page, also after rebuilding
  the object; another ``limit`` raises :class:`ValueError`.  ``ack`` of the
  pending page advances; ``ack`` of the most recently confirmed page (or of
  any other unexpected page number) is a non-advancing no-op.  After the final
  page is acknowledged ``pull`` returns ``None``.
* Rebuilding either end with the same ``refresh_id`` continues the durable
  refresh; a new id on a database whose previous refresh is not finished is
  rejected.  ``close()`` is idempotent and only releases connections; the
  refresh state stays on disk.

All source-side auxiliary state lives in one sidecar SQLite database next to
the source file (inside the source directory).  Source ``accepted`` reads use
short-lived connections and never keep a read transaction across an API call,
so an independent ``PRAGMA wal_checkpoint(TRUNCATE)`` is never blocked by this
module.  Only the standard library is used; Python 3.9+.
"""
from __future__ import annotations

import hashlib
import os
import pickle
import sqlite3
import sys

# The module lives next to clock_gate.py; make the import robust regardless
# of the caller's working directory / sys.path.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from clock_gate import (  # noqa: E402
    MAX_PAYLOAD_BYTES,
    _check_name,
    _check_tick,
)

MAX_PAGE_LIMIT = 16
FENCE_PREFIX = 'fence-'
FENCE_HASH_CHARS = 46  # 6 + 46 == 52 <= 64

# Pickle protocol 4 is understood by every supported Python (3.9+) and gives
# a stable canonical encoding for our own durable page/fingerprint blobs.
_PICKLE_PROTOCOL = 4

_PHASE_PREFETCH = 'prefetch'
_PHASE_FROZEN = 'frozen'
_PHASE_DONE = 'done'

_TARGET_RECEIVING = 'receiving'
_TARGET_ACTIVE = 'active'


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def _connect(path):
    """Open a SQLite connection with a bounded busy wait."""
    db = sqlite3.connect(os.fspath(path), timeout=30.0)
    db.execute('PRAGMA busy_timeout = 5000')
    return db


def _fingerprint(change):
    """Stable SHA-256 fingerprint of one exact change tuple."""
    digest = hashlib.sha256()
    digest.update(pickle.dumps(change, protocol=_PICKLE_PROTOCOL))
    return digest.digest()


def _make_fence(refresh_id, rows):
    """Build the stable <=64-char fence for one frozen snapshot."""
    hasher = hashlib.sha256()
    hasher.update(refresh_id.encode('utf-8'))
    hasher.update(b'\x00')
    for peer, event_id, payload, earliest, latest in rows:
        hasher.update(peer.encode('utf-8'))
        hasher.update(b'\x00')
        hasher.update(event_id.encode('utf-8'))
        hasher.update(b'\x00')
        hasher.update(bytes(payload))
        hasher.update(int(earliest).to_bytes(8, 'big', signed=True))
        hasher.update(int(latest).to_bytes(8, 'big', signed=True))
    return FENCE_PREFIX + hasher.hexdigest()[:FENCE_HASH_CHARS]


def _directory_size(path):
    """Sum the logical sizes (``st_size``) of every file under ``path``."""
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def _read_source_snapshot(source_path):
    """Read the complete committed ``accepted`` view in Python key order.

    One explicit read transaction backs the single SELECT, so every row and
    payload comes from one committed snapshot even if another connection
    commits meanwhile.  The connection is closed before returning; no read
    view survives across an API call.
    """
    db = _connect(source_path)
    try:
        db.isolation_level = None  # autocommit: we control the transaction
        db.execute('BEGIN')
        try:
            raw = db.execute(
                'SELECT peer, event_id, payload, earliest, latest '
                'FROM accepted'
            ).fetchall()
            db.execute('COMMIT')
        except BaseException:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
    finally:
        db.close()

    rows = []
    for peer, event_id, payload, earliest, latest in raw:
        rows.append((
            str(peer), str(event_id), bytes(payload),
            int(earliest), int(latest),
        ))
    # Python string order is the contract; SQLite's BINARY collation agrees
    # for UTF-8 but we never rely on the database ordering.
    rows.sort(key=lambda row: (row[0], row[1]))
    return tuple(rows)


def _prefetch_changes(source_path, after_key, limit):
    """Return up to ``limit`` current put changes after ``after_key``.

    Keys are listed first (small columns) and ordered in Python; only the
    selected rows' payloads are fetched with primary-key point lookups.  A
    row that disappears between the two reads is skipped.  This is best-effort
    material, exactly as the prefetch contract allows.
    """
    db = _connect(source_path)
    try:
        keys = [(str(peer), str(event_id))
                for peer, event_id in db.execute(
                    'SELECT peer, event_id FROM accepted')]
    finally:
        db.close()

    keys.sort()
    if after_key is not None:
        keys = [key for key in keys if key > after_key]

    changes = []
    db = _connect(source_path)
    try:
        for peer, event_id in keys:
            if len(changes) >= limit:
                break
            row = db.execute(
                'SELECT payload, earliest, latest FROM accepted '
                'WHERE peer = ? AND event_id = ?',
                (peer, event_id)).fetchone()
            if row is None:
                continue  # purged/replaced concurrently between scans
            payload, earliest, latest = row
            changes.append((
                'put', peer, event_id, bytes(payload),
                int(earliest), int(latest),
            ))
    finally:
        db.close()
    return tuple(changes)


def _validate_limit(limit):
    if isinstance(limit, bool) or not isinstance(limit, int) \
            or not (1 <= limit <= MAX_PAGE_LIMIT):
        raise ValueError(
            f'limit must be an integer in [1, {MAX_PAGE_LIMIT}]')
    return limit


def _validate_page(page, expected_refresh_id):
    """Validate a received page and return its canonical tuple form.

    Raises :class:`ValueError` for any protocol/shape/identity violation.  The
    returned structure always uses tuples and ``bytes`` payloads so persisted
    comparison is canonical.
    """
    if not isinstance(page, tuple) or len(page) != 4:
        raise ValueError(
            'page must be a (refresh_id, page_no, changes, fence) tuple')
    refresh_id, page_no, changes, fence = page

    if not isinstance(refresh_id, str) or refresh_id != expected_refresh_id:
        raise ValueError('page refresh_id does not match this ReplicaTarget')
    if isinstance(page_no, bool) or not isinstance(page_no, int) \
            or page_no < 1:
        raise ValueError('page_no must be a positive integer')
    if not isinstance(changes, tuple):
        raise ValueError('page changes must be a tuple')

    canonical_changes = []
    for change in changes:
        if not isinstance(change, tuple) or not change:
            raise ValueError('each change must be a non-empty tuple')
        kind = change[0]
        if kind == 'put':
            if len(change) != 6:
                raise ValueError(
                    "put change must be ('put', peer, event_id, payload, "
                    'earliest, latest)')
            _tag, peer, event_id, payload, earliest, latest = change
            _check_name(peer)
            _check_name(event_id)
            if not isinstance(payload, (bytes, bytearray)):
                raise ValueError('put payload must be bytes-like')
            if len(payload) > MAX_PAYLOAD_BYTES:
                raise ValueError(
                    f'payload exceeds the {MAX_PAYLOAD_BYTES} byte limit')
            earliest = _check_tick(earliest, 'earliest')
            latest = _check_tick(latest, 'latest')
            canonical_changes.append((
                'put', peer, event_id, bytes(payload), earliest, latest))
        elif kind == 'delete':
            if len(change) != 3:
                raise ValueError(
                    "delete change must be ('delete', peer, event_id)")
            _tag, peer, event_id = change
            _check_name(peer)
            _check_name(event_id)
            canonical_changes.append(('delete', peer, event_id))
        else:
            raise ValueError(f'unknown change kind: {kind!r}')

    if canonical_changes:
        if fence is not None:
            raise ValueError('ordinary pages must carry fence=None')
    elif not isinstance(fence, str) or not (1 <= len(fence) <= 64):
        raise ValueError('the final page must carry a non-empty '
                         '1..64 character fence')

    return refresh_id, page_no, tuple(canonical_changes), fence


# ---------------------------------------------------------------------------
# Source
# ---------------------------------------------------------------------------

class ReplicaSource:
    """Drive one resumable refresh of a ``MultiPeerIntake`` source database.

    The refresh state (page numbering, the exact unacknowledged page, the
    prefetch cursor, delivered-key fingerprints and the frozen snapshot) is
    persisted in a sidecar SQLite database next to ``path``.  Constructing the
    object again with the same ``refresh_id`` continues the refresh; a new id
    while another refresh on this directory is unfinished raises
    :class:`RuntimeError`.
    """

    def __init__(self, path, refresh_id):
        self._source_path = os.fspath(path)
        self._refresh_id = _check_name(refresh_id)
        self._closed = False

        state_path = self._state_path(self._source_path)
        self._state_path = state_path
        self._db = _connect(state_path)
        try:
            # Our own auxiliary database never needs WAL; rollback-journal
            # mode leaves only the state file behind after commits.
            self._db.execute('PRAGMA journal_mode = DELETE')
            self._init_schema()
            self._open_refresh()
        except BaseException:
            self._db.close()
            raise

    # ------------------------------------------------------------- public API

    def pull(self, limit):
        """Return the next page, or the unchanged unacknowledged page.

        Returns ``None`` once the refresh is finished (the final page has
        been acknowledged) or while prefetch has no more current rows to
        scan -- in the latter case the caller may then call :meth:`freeze`.
        """
        self._require_open()
        _validate_limit(limit)

        state = self._load_state()
        (phase, fence, next_page_no, pending_page_no, pending_limit,
         pending_blob, _last_acked, scan_peer, scan_event, exhausted,
         corr_done) = state

        if phase == _PHASE_DONE:
            return None

        if pending_page_no is not None:
            # The one-page window: re-emit the exact page with its original
            # limit, including after a full object/database reopen.
            if limit != pending_limit:
                raise ValueError(
                    f'page {pending_page_no} is unacknowledged and was pulled '
                    f'with limit={pending_limit}; re-pull must use the same '
                    f'limit (got {limit})')
            return pickle.loads(pending_blob)

        if phase == _PHASE_PREFETCH:
            after_key = None if scan_peer is None else (scan_peer, scan_event)
            changes = _prefetch_changes(self._source_path, after_key, limit)
            if not changes:
                if not exhausted:
                    self._db.execute(
                        'UPDATE rs_refresh SET exhausted = 1 '
                        'WHERE refresh_id = ?', (self._refresh_id,))
                    self._db.commit()
                return None

            page = (self._refresh_id, next_page_no, changes, None)
            self._store_pending(page, limit)
            return page

        # Frozen phase: serve deterministic correction pages, then the final
        # empty page carrying the frozen fence.
        plan = self._correction_plan()
        remaining = plan[corr_done:]
        if not remaining:
            page = (self._refresh_id, next_page_no, (), fence)
        else:
            batch = tuple(remaining[:limit])
            page = (self._refresh_id, next_page_no, batch, None)
        self._store_pending(page, limit)
        return page

    def ack(self, page_no):
        """Confirm the current unacknowledged page.

        Acknowledging the pending page advances the scan/correction cursor and
        releases the one-page window.  Acknowledging the most recently
        confirmed page is a no-op (a duplicated acknowledgement).  Any other
        page number is likewise ignored without advancing: a wrong or
        duplicated ACK can never move the delivery window, and recovery always
        re-pulls the pending page.  Calls on a closed object raise
        :class:`RuntimeError`.
        """
        self._require_open()

        state = self._load_state()
        (phase, _fence, _next, pending_page_no, _pending_limit, pending_blob,
         _last_acked, _scan_peer, _scan_event, _exhausted, corr_done) = state

        if phase == _PHASE_DONE:
            return

        if pending_page_no is not None and page_no == pending_page_no:
            page = pickle.loads(pending_blob)
            self._confirm_pending(page, phase, corr_done)
            return

        # Duplicate of the last confirmed page, an older/future page number or
        # any other marker: the delivery window must not move.
        return None

    def freeze(self):
        """Fix the current complete committed view and return its fence.

        Requires the prefetch scan to have been exhausted (a ``pull`` returned
        ``None``).  Repeated calls -- including after source changes or an
        object rebuild -- return the original fence.
        """
        self._require_open()
        state = self._load_state()
        (phase, fence, _next, _pending, _plimit, _pblob, _last,
         _scan_peer, _scan_event, exhausted, _corr) = state

        if phase in (_PHASE_FROZEN, _PHASE_DONE):
            if fence:
                return fence
            raise RuntimeError('frozen refresh is missing its fence')

        if phase != _PHASE_PREFETCH or not exhausted:
            raise RuntimeError(
                'freeze() requires prefetch to be exhausted: call pull() '
                'until it returns None first')

        rows = _read_source_snapshot(self._source_path)
        fence = _make_fence(self._refresh_id, rows)

        with self._db:
            self._db.execute(
                'DELETE FROM rs_frozen WHERE refresh_id = ?',
                (self._refresh_id,))
            self._db.executemany(
                'INSERT INTO rs_frozen '
                '(refresh_id, peer, event_id, payload, earliest, latest) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                [(self._refresh_id, peer, event_id, payload,
                  earliest, latest) for peer, event_id, payload,
                  earliest, latest in rows])
            self._db.execute(
                "UPDATE rs_refresh SET phase = 'frozen', fence = ? "
                'WHERE refresh_id = ?',
                (fence, self._refresh_id))
        return fence

    def close(self):
        """Release the auxiliary connection.  Idempotent; never cancels."""
        if self._closed:
            return
        self._closed = True
        try:
            self._db.close()
        except sqlite3.Error:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # ------------------------------------------------------------- internals

    @staticmethod
    def _state_path(source_path):
        absolute = os.path.abspath(os.fspath(source_path))
        # Sidecar inside the source directory; the name never collides with
        # the intake database, its WAL/SHM or SQLite journal files.
        return absolute + '.replica-state.db'

    def _init_schema(self):
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS rs_meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS rs_refresh (
                refresh_id      TEXT PRIMARY KEY,
                phase           TEXT NOT NULL,
                fence           TEXT,
                next_page_no    INTEGER NOT NULL,
                pending_page_no INTEGER,
                pending_limit   INTEGER,
                pending_blob    BLOB,
                last_acked      INTEGER NOT NULL DEFAULT 0,
                scan_peer       TEXT,
                scan_event      TEXT,
                exhausted       INTEGER NOT NULL DEFAULT 0,
                corr_done       INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS rs_delivered (
                refresh_id TEXT NOT NULL,
                peer       TEXT NOT NULL,
                event_id   TEXT NOT NULL,
                page_no    INTEGER NOT NULL,
                fingerprint BLOB NOT NULL,
                PRIMARY KEY (refresh_id, peer, event_id)
            );
            CREATE TABLE IF NOT EXISTS rs_frozen (
                refresh_id TEXT NOT NULL,
                peer       TEXT NOT NULL,
                event_id   TEXT NOT NULL,
                payload    BLOB NOT NULL,
                earliest   INTEGER NOT NULL,
                latest     INTEGER NOT NULL,
                PRIMARY KEY (refresh_id, peer, event_id)
            );
            """)
        self._db.commit()

    def _open_refresh(self):
        row = self._db.execute(
            'SELECT phase FROM rs_refresh WHERE refresh_id = ?',
            (self._refresh_id,)).fetchone()
        if row is not None:
            # Rebuild of an already started (or finished) refresh: continue.
            return

        active = self._db.execute(
            "SELECT value FROM rs_meta WHERE key = 'active_refresh'"
        ).fetchone()
        if active is not None and active[0] != self._refresh_id:
            active_row = self._db.execute(
                'SELECT phase FROM rs_refresh WHERE refresh_id = ?',
                (active[0],)).fetchone()
            if active_row is None or active_row[0] != _PHASE_DONE:
                raise RuntimeError(
                    f'source database already serves refresh '
                    f'{active[0]!r}; wait for it to finish before starting '
                    f'{self._refresh_id!r}')

        with self._db:
            self._db.execute(
                'INSERT INTO rs_refresh (refresh_id, phase, next_page_no) '
                'VALUES (?, ?, 1)',
                (self._refresh_id, _PHASE_PREFETCH))
            self._db.execute(
                "INSERT OR REPLACE INTO rs_meta (key, value) "
                "VALUES ('active_refresh', ?)",
                (self._refresh_id,))

    def _require_open(self):
        if self._closed:
            raise RuntimeError('ReplicaSource is closed')

    def _load_state(self):
        row = self._db.execute(
            'SELECT phase, fence, next_page_no, pending_page_no, '
            'pending_limit, pending_blob, last_acked, scan_peer, '
            'scan_event, exhausted, corr_done '
            'FROM rs_refresh WHERE refresh_id = ?',
            (self._refresh_id,)).fetchone()
        if row is None:  # pragma: no cover - constructor always inserts
            raise RuntimeError(f'unknown refresh {self._refresh_id!r}')
        return row

    def _store_pending(self, page, limit):
        page_no = page[1]
        next_page_no = page_no + 1
        blob = pickle.dumps(page, protocol=_PICKLE_PROTOCOL)
        with self._db:
            self._db.execute(
                'UPDATE rs_refresh SET next_page_no = ?, '
                'pending_page_no = ?, pending_limit = ?, '
                'pending_blob = ? WHERE refresh_id = ?',
                (next_page_no, page_no, limit, blob, self._refresh_id))

    def _confirm_pending(self, page, phase, corr_done):
        page_no = page[1]
        changes = page[2]

        with self._db:
            if not changes:
                # Final page confirmed: the whole refresh is complete.
                self._db.execute(
                    "UPDATE rs_refresh SET phase = 'done', "
                    'pending_page_no = NULL, pending_limit = NULL, '
                    'pending_blob = NULL, last_acked = ? '
                    'WHERE refresh_id = ?',
                    (page_no, self._refresh_id))
                return

            if phase == _PHASE_PREFETCH:
                scan_peer = self._db.execute(
                    'SELECT scan_peer FROM rs_refresh WHERE refresh_id = ?',
                    (self._refresh_id,)).fetchone()[0]
                scan_event = self._db.execute(
                    'SELECT scan_event FROM rs_refresh WHERE refresh_id = ?',
                    (self._refresh_id,)).fetchone()[0]
                last_key = (scan_peer, scan_event) if scan_peer is not None \
                    else None
                for change in changes:
                    # Prefetch pages contain only put changes.
                    _kind, peer, event_id, _payload, _lo, _hi = change
                    key = (peer, event_id)
                    if last_key is None or key > last_key:
                        last_key = key
                    self._db.execute(
                        'INSERT OR REPLACE INTO rs_delivered '
                        '(refresh_id, peer, event_id, page_no, fingerprint) '
                        'VALUES (?, ?, ?, ?, ?)',
                        (self._refresh_id, peer, event_id, page_no,
                         _fingerprint(change)))
                self._db.execute(
                    'UPDATE rs_refresh SET pending_page_no = NULL, '
                    'pending_limit = NULL, pending_blob = NULL, '
                    'last_acked = ?, scan_peer = ?, scan_event = ? '
                    'WHERE refresh_id = ?',
                    (page_no, last_key[0], last_key[1],
                     self._refresh_id))
            else:
                # Correction page: advance the deterministic plan cursor.
                self._db.execute(
                    'UPDATE rs_refresh SET pending_page_no = NULL, '
                    'pending_limit = NULL, pending_blob = NULL, '
                    'last_acked = ?, corr_done = ? '
                    'WHERE refresh_id = ?',
                    (page_no, corr_done + len(changes),
                     self._refresh_id))

    def _correction_plan(self):
        """Deterministic ordered corrections against the frozen snapshot.

        Compares every frozen row with the exact change fingerprint recorded
        when it was prefetched: identical content is skipped (the row was
        delivered once and must not be resent); mismatches and never-prefetched
        frozen keys become puts; prefetched keys absent from the freeze become
        deletes.  The plan is stable across rebuilds because both tables are
        immutable after freezing.
        """
        frozen_rows = self._db.execute(
            'SELECT peer, event_id, payload, earliest, latest '
            'FROM rs_frozen WHERE refresh_id = ?',
            (self._refresh_id,)).fetchall()
        frozen = {}
        for peer, event_id, payload, earliest, latest in frozen_rows:
            frozen[(peer, event_id)] = (
                bytes(payload), int(earliest), int(latest))

        delivered = {
            (peer, event_id): fingerprint
            for peer, event_id, fingerprint in self._db.execute(
                'SELECT peer, event_id, fingerprint FROM rs_delivered '
                'WHERE refresh_id = ?', (self._refresh_id,))
        }

        plan = []
        for key in sorted(set(frozen) | set(delivered)):
            if key in frozen:
                payload, earliest, latest = frozen[key]
                change = (
                    'put', key[0], key[1], payload, earliest, latest)
                if delivered.get(key) == _fingerprint(change):
                    continue  # unchanged row already delivered once
                plan.append(change)
            else:
                plan.append(('delete', key[0], key[1]))
        return tuple(plan)


# ---------------------------------------------------------------------------
# Target
# ---------------------------------------------------------------------------

class ReplicaTarget:
    """Persist one refresh's pages and atomically activate its new replica.

    The target database is independent of the source: this class never opens
    the source path.  Normal pages are applied to a per-refresh staging table;
    the current ``read_replica`` version lives in separate activated tables
    and is only replaced inside the same transaction that commits the ordered
    final page.
    """

    def __init__(self, path, refresh_id):
        self._path = os.fspath(path)
        self._refresh_id = _check_name(refresh_id)
        self._closed = False

        parent = os.path.dirname(os.path.abspath(self._path))
        if parent:
            os.makedirs(parent, exist_ok=True)

        self._db = _connect(self._path)
        try:
            self._init_schema()
            self._open_refresh()
        except BaseException:
            self._db.close()
            raise

    # ------------------------------------------------------------- public API

    def receive(self, page):
        """Validate, persist and apply one page; return its ``page_no``.

        A repeated delivery of the most recently received identical page is
        idempotent and returns that page number without reapplying.  Every
        protocol/sequence/identity violation raises :class:`ValueError` and
        leaves progress and the readable replica untouched.
        """
        self._require_open()
        refresh_id, page_no, changes, fence = _validate_page(
            page, self._refresh_id)

        row = self._db.execute(
            'SELECT last_page_no, status FROM rt_refresh WHERE refresh_id = ?',
            (refresh_id,)).fetchone()
        if row is None:  # pragma: no cover - constructor inserts the row
            raise ValueError(f'unknown target refresh {refresh_id!r}')
        last_page_no, status = row

        if status == _TARGET_ACTIVE:
            # The final page already switched the replica.  Only an identical
            # replay of that last page is accepted (receipt-loss recovery).
            if page_no == last_page_no:
                return self._replay_last(refresh_id, page_no,
                                         (refresh_id, page_no, changes, fence))
            raise ValueError(
                'refresh is complete; no new pages may be received after the '
                'final page')

        if page_no == last_page_no and last_page_no > 0:
            return self._replay_last(refresh_id, page_no,
                                     (refresh_id, page_no, changes, fence))
        if page_no < last_page_no:
            raise ValueError(
                f'stale page {page_no}: the target already received through '
                f'page {last_page_no}')
        if page_no != last_page_no + 1:
            raise ValueError(
                f'page sequence gap: expected page {last_page_no + 1}, '
                f'received page {page_no}')

        is_final = not changes
        canonical_page = (refresh_id, page_no, changes, fence)

        try:
            with self._db:
                # Page bytes and progress commit together with the application
                # of its changes, so a crash after the commit is exactly the
                # "receive committed, source ack lost" recovery point.
                self._db.execute(
                    'INSERT INTO rt_page (refresh_id, page_no, blob) '
                    'VALUES (?, ?, ?)',
                    (refresh_id, page_no,
                     pickle.dumps(canonical_page, protocol=_PICKLE_PROTOCOL)))
                self._db.execute(
                    'UPDATE rt_refresh SET last_page_no = ? '
                    'WHERE refresh_id = ?',
                    (page_no, refresh_id))

                for change in changes:
                    self._apply_stage_change(refresh_id, change)

                if is_final:
                    # One transaction: replace the activated row set and the
                    # current pointer.  Readers on another connection see
                    # either the old complete version or the new one.
                    self._db.execute('DELETE FROM rt_rows')
                    self._db.execute(
                        'INSERT INTO rt_rows '
                        '(peer, event_id, payload, earliest, latest) '
                        'SELECT peer, event_id, payload, earliest, latest '
                        'FROM rt_stage WHERE refresh_id = ?',
                        (refresh_id,))
                    self._db.execute(
                        'INSERT OR REPLACE INTO rt_current '
                        '(id, refresh_id, fence) VALUES (1, ?, ?)',
                        (refresh_id, fence))
                    self._db.execute(
                        "UPDATE rt_refresh SET status = 'active', fence = ? "
                        'WHERE refresh_id = ?',
                        (fence, refresh_id))
        except sqlite3.Error as exc:
            raise ValueError(f'page could not be persisted: {exc}') from exc

        return page_no

    def close(self):
        """Release the database connection.  Idempotent; state stays durable."""
        if self._closed:
            return
        self._closed = True
        try:
            self._db.close()
        except sqlite3.Error:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # ------------------------------------------------------------- internals

    def _init_schema(self):
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS rt_refresh (
                refresh_id   TEXT PRIMARY KEY,
                last_page_no INTEGER NOT NULL DEFAULT 0,
                status       TEXT NOT NULL DEFAULT 'receiving',
                fence        TEXT
            );
            CREATE TABLE IF NOT EXISTS rt_page (
                refresh_id TEXT NOT NULL,
                page_no    INTEGER NOT NULL,
                blob       BLOB NOT NULL,
                PRIMARY KEY (refresh_id, page_no)
            );
            CREATE TABLE IF NOT EXISTS rt_stage (
                refresh_id  TEXT NOT NULL,
                peer        TEXT NOT NULL,
                event_id    TEXT NOT NULL,
                payload     BLOB NOT NULL,
                earliest    INTEGER NOT NULL,
                latest      INTEGER NOT NULL,
                PRIMARY KEY (refresh_id, peer, event_id)
            );
            CREATE TABLE IF NOT EXISTS rt_current (
                id          INTEGER PRIMARY KEY CHECK (id = 1),
                refresh_id  TEXT NOT NULL,
                fence       TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS rt_rows (
                peer      TEXT NOT NULL,
                event_id  TEXT NOT NULL,
                payload   BLOB NOT NULL,
                earliest  INTEGER NOT NULL,
                latest    INTEGER NOT NULL,
                PRIMARY KEY (peer, event_id)
            );
            """)
        self._db.commit()

    def _open_refresh(self):
        # One database serves one refresh at a time.  Rebuilding the same id
        # continues it; a different id while an unfinished stream is stored is
        # a caller contract violation.  An already activated (completed)
        # refresh does not block the next round on the same mirror file.
        other = self._db.execute(
            "SELECT refresh_id FROM rt_refresh "
            "WHERE status = 'receiving' AND refresh_id <> ? LIMIT 1",
            (self._refresh_id,)).fetchone()
        if other is not None:
            raise RuntimeError(
                f'target database already has an unfinished refresh '
                f'{other[0]!r}; finish it before opening '
                f'{self._refresh_id!r}')

        self._db.execute(
            'INSERT OR IGNORE INTO rt_refresh (refresh_id) VALUES (?)',
            (self._refresh_id,))
        self._db.commit()

    def _require_open(self):
        if self._closed:
            raise RuntimeError('ReplicaTarget is closed')

    def _replay_last(self, refresh_id, page_no, canonical_page):
        stored = self._db.execute(
            'SELECT blob FROM rt_page WHERE refresh_id = ? AND page_no = ?',
            (refresh_id, page_no)).fetchone()
        if stored is not None:
            try:
                original = pickle.loads(stored[0])
            except pickle.PickleError:
                original = None
            if original == canonical_page:
                return page_no  # already applied and persisted: no re-apply
        raise ValueError(
            f'page {page_no} was already received with different content')

    def _apply_stage_change(self, refresh_id, change):
        if change[0] == 'put':
            _kind, peer, event_id, payload, earliest, latest = change
            self._db.execute(
                'INSERT OR REPLACE INTO rt_stage '
                '(refresh_id, peer, event_id, payload, earliest, latest) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                (refresh_id, peer, event_id, payload, earliest, latest))
        else:
            _kind, peer, event_id = change
            # Deleting a currently missing key is explicitly a no-op.
            self._db.execute(
                'DELETE FROM rt_stage '
                'WHERE refresh_id = ? AND peer = ? AND event_id = ?',
                (refresh_id, peer, event_id))


# ---------------------------------------------------------------------------
# Independent read entry point
# ---------------------------------------------------------------------------

def read_replica(path):
    """Return the activated mirror version, or ``None``.

    Returns ``(refresh_id, fence, rows)`` where ``rows`` is a tuple of the
    original ``records()`` row tuples ``(peer, event_id, payload, earliest,
    latest)`` sorted by Python ``(peer, event_id)``.  Uses its own short-lived
    connection, so inspection reads never participate in refresh build
    transactions and never see a half-switched version.
    """
    target_path = os.fspath(path)
    if not os.path.exists(target_path):
        return None

    db = _connect(target_path)
    try:
        try:
            current = db.execute(
                'SELECT refresh_id, fence FROM rt_current WHERE id = 1'
            ).fetchone()
            if current is None:
                return None
            refresh_id, fence = current
            raw_rows = db.execute(
                'SELECT peer, event_id, payload, earliest, latest '
                'FROM rt_rows'
            ).fetchall()
        except sqlite3.Error:
            # The file exists but is not an activated replica database.
            return None
    finally:
        db.close()

    rows = tuple(
        (str(peer), str(event_id), bytes(payload),
         int(earliest), int(latest))
        for peer, event_id, payload, earliest, latest in raw_rows
    )
    rows = tuple(sorted(rows, key=lambda row: (row[0], row[1])))
    return refresh_id, fence, rows
