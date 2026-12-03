# Clock-calibrated event intake

`probe` and `reply` exchange timestamps across a connected datagram socket. Given local send and receive plus remote receive and send timestamps, `Calibration` bounds remote-minus-local offset without assuming symmetric transit. It intersects the intervals from recent samples, expires old observations and invalidates calibration if a new interval contradicts the current one.

`Collector.ingest` translates each remote timestamp to a local interval. It stores an event and the resulting interval in SQLite only if every possible local timestamp lies in the configured freshness window. An uncertain event can be kept and retried by the caller after new observations. A known old or future event and uncalibrated events are reported separately. `records` reads admitted payloads and their bounds.

Use one trusted peer with one exchange in flight, an agreed integer tick unit, a stable offset over the calibration lifetime and a nondecreasing local clock. Absolute monotonic timestamps from different machines may use different origins. Time synchronization, clock drift compensation and duplicate suppression are outside the baseline. The demo exchanges real local datagrams using synthetic tick values and writes a temporary database.

Python 3.9+ with POSIX socket pairs and the standard library. No packages to install.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest discover -v
.venv/bin/python -B demo.py
```

```text
offset=(27, 33) decisions=('accepted', 'uncertain', 'expired') narrowed=(29, 31) retry=accepted stored=((b'first', 110, 116), (b'delayed', 120, 122))
```

## Multiple peers with independent clocks

`MultiPeerIntake(path, peers, *, bind_host, lifetime, max_age, probe_timeout, socket_factory=default_socket_factory)` runs the same intake for several devices, each with its own clock and its own `Calibration`.

* `peers` maps peer names (1–64 characters) to distinct fixed IPv4 UDP endpoints, either `('127.0.0.1', port)` tuples or `'127.0.0.1:port'` strings; at most 16 peers. `bind_host` is the collector's local IPv4 address.
* Every collector UDP socket is opened through `socket_factory()` (the default builds a fresh unbound `AF_INET/SOCK_DGRAM` socket with the standard library). The intake binds each socket to `(bind_host, 0)`; one probe owns one socket and its ephemeral port is that exchange's return address. At most two probes are live globally (one per peer), so at most two sockets are open; `close()` closes them and the database.
* `submit(peer, event_id, remote_time, payload, deliver_by, now)` returns the current status: `pending`, `accepted`, `expired`, `future` or `deadline`. Identities are `(peer, event_id)` with both names 1–64 characters, payload at most 64 KiB and all ticks integers in `[0, 10**12]`; caller ticks may repeat but must not go backwards. Up to 64 distinct identities and 64 probe sends per instance. Re-submitting the same identity with the same values returns the current status; changed values or the identity cap raise `ValueError`. `status(peer, event_id)` queries memory and `records()` reads SQLite rows `(peer, event_id, payload, earliest, latest)`. Each instance owns its database file; committed rows survive `close()`.
* `advance(now)` never blocks and uses the same `now` as the local send and receive tick. In order it: terminates events with `now >= deliver_by` as `deadline` and expires requests with `now >= started + probe_timeout`; cancels probes of peers that no longer have pending events; drains already-queued datagrams non-blockingly; accepts a reply only from the configured peer address, with the exact reply frame and the original four-point timestamp constraints for *that* request; feeds the peer's calibration; re-evaluates pending events with the updated calibration (the delivery deadline always wins); cancels probes whose peers finished; then fills free slots from peers still pending without a probe, choosing the earliest pending `deliver_by` and breaking ties by peer name. After the 64-probe cap it still processes in-flight replies and deadlines.
* A contradictory sample applies the existing `Calibration` discontinuity semantics to that peer alone: its calibration is cleared, while other peers' evidence and already committed rows keep working. Bad frames, wrong-source datagrams, late replies and duplicates never change evidence and never release the current request's slot.
* `make_probe_reply(request, remote_received, remote_sent)` is the peer-side helper: given the raw request bytes the peer received and its own two ticks, it returns the raw reply bytes to send back to the request's source address. Unrecognized requests raise `ValueError`.

### Minimal runnable example

The script `multi_peer_example.py` uses real loopback UDP, manual ticks and a temporary SQLite database. It submits one event due late and one due at tick 12, advances the tick, queues the first reply before the timeout boundary, and shows the resend and final delivery:

```python
import socket
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import MultiPeerIntake, make_probe_reply


def main():
    peer_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    peer_sock.bind(('127.0.0.1', 0))
    peer_addr = peer_sock.getsockname()
    peer_sock.settimeout(2)

    with TemporaryDirectory() as tmp:
        intake = MultiPeerIntake(
            Path(tmp) / 'multi.db',
            {'P': peer_addr},
            bind_host='127.0.0.1',
            lifetime=30, max_age=10, probe_timeout=3,
        )

        # Tick 10: two observations for the same peer.  submit() only records;
        # it never sends a probe.  'due' has deadline 12, 'reading' has 40.
        print('submit reading ->',
              intake.submit('P', 'reading', 100, b'hello', 40, now=10))
        print('submit due     ->',
              intake.submit('P', 'due', 100, b'late-payload', 12, now=10))

        intake.advance(10)  # sends probe #1; its request tick is started=10
        request1, source1 = peer_sock.recvfrom(65535)
        print('peer got request #1 from the collector socket')

        # The peer answers request #1.  The reply is queued in the collector
        # before the next advance, whose tick is exactly the timeout boundary.
        stale_reply = make_probe_reply(request1, remote_received=104, remote_sent=106)
        peer_sock.sendto(stale_reply, source1)

        intake.advance(13)  # 13 >= started(10) + probe_timeout(3): request #1 expires
        print('after advance(13): reading =', intake.status('P', 'reading'),
              '| due =', intake.status('P', 'due'))

        # The expired request's socket was drained and closed; the same advance
        # opens a fresh probe (#2) from a NEW return address.
        request2, source2 = peer_sock.recvfrom(65535)
        print('peer got request #2 from a new return address?',
              source2[1] != source1[1])

        # The old reply bytes were consumed on request #1's dead socket and
        # became no sample.  Answer the CURRENT request #2 with ticks that fit
        # its own four-point constraints (started=13, received at tick 14).
        fresh_reply = make_probe_reply(request2, remote_received=104, remote_sent=105)
        peer_sock.sendto(fresh_reply, source2)

        intake.advance(14)
        print('after advance(14): reading =', intake.status('P', 'reading'))
        print('records =', intake.records())

        intake.close()

    peer_sock.close()


if __name__ == '__main__':
    main()
```

Run it:

```sh
python3 -B multi_peer_example.py
```

Output (ephemeral loopback ports are not printed):

```text
submit reading -> pending
submit due     -> pending
peer got request #1 from the collector socket
after advance(13): reading = pending | due = deadline
peer got request #2 from a new return address? True
after advance(14): reading = accepted
records = (('P', 'reading', b'hello', 9, 9),)
```

How to read it:

1. **Advancing the tick.** All decisions happen inside `advance(now)` with the caller's integer clock; there is no background timer and `advance` never waits on the network. `submit(..., now=10)` only stores the observation and evaluates it at tick 10; the probe is sent by `advance(10)` with `started=10`.
2. **Pending vs deadline.** At `advance(13)`, `P/due` has `deliver_by=12 <= 13`, so it terminates as `deadline` and is never written. `P/reading` still has `deliver_by=40`; with no usable calibration it stays `pending`.
3. **Why the timed-out reply belongs to no next probe.** Request #1 is expired at the call start because `now >= started + probe_timeout` (`13 >= 10 + 3`); its queued reply is read from request #1's own socket and discarded as late. Replies are matched to an exchange by the request socket/return address plus the configured source peer and the four timestamp constraints against that request's `started` and the receive tick. A reply for an expired, cancelled or completed request can never become a calibration sample, and the old reply's timestamps describe the old exchange — attributing them to probe #2 would merge two exchanges. The same `advance(13)` therefore opens probe #2 on a new socket with a new return port (`new return address? True`). The valid answer to probe #2, checked against `started=13` and the tick-14 receive, gives offset interval `[91, 91]`; remote time `100` maps to local interval `[9, 9]`, which lies inside the freshness window `[14-10, 14] = [4, 14]`, so `P/reading` is admitted once as `('P', 'reading', b'hello', 9, 9)`.

The end-to-end acceptance scenario from the task brief (three peers P/R/Q, slot priority by deadline, pre-queued stale reply, wrong-source and bad packets, per-peer calibration contradiction, exact SQLite intervals and one insert per event) is in `test_multi_peer.py` and runs with the same unittest command above.

## Rolling replacement of the intake worker

`rolling_intake.py` provides `RollingIntake(path, peers, *, bind_host, lifetime, max_age, probe_timeout)`, a runtime entry for swapping the `MultiPeerIntake` worker during an upgrade: the object starts an independent operating-system process that owns the real `MultiPeerIntake` logic, its SQLite connection and its UDP sockets; the control process only serializes calls and orchestrates the swap. It uses Linux Python 3.9+ and the standard library with real IPv4 UDP.

* `active_pid` is the PID of the process currently serving the instance. The control object proxies `submit`, `status`, `advance` and `records` with the identical signatures, validation and results as `MultiPeerIntake`; calls are serial and may pause between any two, while peers may send datagrams at any phase.
* `prepare_replacement()` starts one candidate process and returns its PID once its own intake is ready to receive the handover state. At most one candidate exists per `RollingIntake`; preparing again while a candidate is owned raises `RuntimeError`. If the candidate fails to start or become ready it raises `OSError`; the active worker keeps serving and preparation can be retried.
* `promote(pid, *, permit=None)` accepts only the PID returned by the latest `prepare_replacement()` — any other PID (including `active_pid`) raises `ValueError`. After the candidate is ready and before takeover, the control process calls the optional `permit(pid)` exactly once; the hook may inspect or terminate the candidate (the deployment system's final authorization) but must not call this object's methods. Omitting the hook means authorization. If the hook returns false, raises, or the candidate was killed inside the hook even though it returned `True`, or the pre-takeover handover communication fails, `promote` returns `False`: the old active process and its original UDP endpoints keep working, the failed candidate is reaped, and a new candidate can be prepared. On success it returns `True`, `active_pid` becomes the candidate PID, and the previous worker has exited and been reaped before the call returns.
* `close()` is idempotent: it shuts down and reaps the active worker and any pending candidate and closes the control pipes. Committed SQLite rows stay in the database file.

The handover continues one logical `MultiPeerIntake` instance at the switch boundary: the last advance tick; each peer's still-valid calibration samples; every pending and terminal identity with its original inputs and status; each in-flight probe's original send tick and receive path (its bound return socket); and the cumulative 64-identity and 64-probe quotas. Runtime configuration, identity rules, result semantics and the database format are unchanged because the candidate runs the unmodified `MultiPeerIntake`. At promotion the active worker snapshots that state and relays the live probe socket descriptors to the candidate over the multiprocessing pipe with `SCM_RIGHTS`; the candidate references the same bound endpoints and receive queues (the same socket held by several processes counts as one under the at-most-two-sockets budget), so an already-sent probe keeps its original return address and a reply already queued at that endpoint — including one sent from inside the `permit` hook — is drained by the active process after the switch. `promote` itself never advances the tick; deadline priority, peer/source validation, the four-point timestamp checks and the at-most-one-insert-per-identity semantics are all preserved. The same database remains compatible with `CohortReader` and `IncidentArchive`.

### Minimal runnable example: candidate killed, keep serving, retry takeover

`rolling_example.py` is the complete script below (`python3 -B rolling_example.py`). It uses one real loopback UDP peer and a temporary database with `probe_timeout=6, max_age=25, lifetime=60`. The first candidate is killed inside the authorization hook (as a deployment system might terminate it at the last moment); `promote` reports `False` and the original worker finishes the original probe's reply on its original endpoint. A second candidate is then authorized and takes over, carrying the calibration and SQLite history into the new process:

```python
import os, signal, socket, sqlite3, time
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import make_probe_reply
from rolling_intake import RollingIntake


def wait_gone(pid, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.02)
    return False


peer_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
peer_sock.bind(('127.0.0.1', 0))
peer_addr = peer_sock.getsockname()
peer_sock.settimeout(2)

with TemporaryDirectory() as tmp:
    db_path = Path(tmp) / 'rolling.db'
    ri = RollingIntake(
        db_path, {'P': peer_addr},
        bind_host='127.0.0.1',
        lifetime=60, max_age=25, probe_timeout=6,
    )
    old_pid = ri.active_pid
    print('active worker pid =', old_pid)

    # Tick 100: the original probe is sent from an ephemeral return endpoint
    # owned by the active worker.
    print('submit P/read ->',
          ri.submit('P', 'read', 300, b'reading-payload', 10 ** 12, now=100))
    ri.advance(100)
    request, source = peer_sock.recvfrom(65535)
    print('peer received the original probe; return port =', source[1])

    # First replacement: the candidate is killed at final authorization.
    candidate = ri.prepare_replacement()
    print('prepared candidate pid =', candidate,
          '| active still =', ri.active_pid)

    def killed_at_authorization(pid):
        os.kill(pid, signal.SIGKILL)
        time.sleep(0.1)
        return True  # the hook reports allowed, but the candidate is dead

    switched = ri.promote(candidate, permit=killed_at_authorization)
    print('promote killed candidate ->', switched,
          '| active_pid unchanged =', ri.active_pid == old_pid,
          '| candidate reaped =', wait_gone(candidate))

    # Rollback: the OLD worker still owns the original endpoint, so answer
    # the first probe at its recorded source and advance to tick 104.
    peer_sock.sendto(make_probe_reply(request, 304, 306), source)
    ri.advance(104)  # Sample(100, 304, 306, 104) -> offset [202, 204]
    print('after rollback advance(104): P/read =', ri.status('P', 'read'),
          '| interval [96, 98]')
    print('records =', ri.records())

    # Retry with a fresh candidate; no permit callback means authorized.
    second = ri.prepare_replacement()
    print('prepared retry candidate pid =', second)
    switched = ri.promote(second)
    print('retry promote ->', switched,
          '| active_pid changed =', ri.active_pid == second,
          '| old worker reaped =', wait_gone(old_pid))

    # The transferred calibration admits P/after immediately in the new
    # process: remote 308 with offset [202, 204] maps to [104, 106] at 108.
    print('new process submit P/after ->',
          ri.submit('P', 'after', 308, b'after-switch', 10 ** 12, now=108))
    ri.advance(108)
    print('final records =', ri.records())

    ri.close()
    print('close idempotent; active (new) worker reaped =', wait_gone(second))
    with sqlite3.connect(db_path) as db:
        print('independent sqlite rows =', db.execute(
            'SELECT peer, event_id, payload, earliest, latest '
            'FROM accepted ORDER BY rowid').fetchall())

peer_sock.close()
```

Typical output (PIDs and the ephemeral return port differ per run):

```text
active worker pid = 729
submit P/read -> pending
peer received the original probe; return port = 36129
prepared candidate pid = 730 | active still = 729
promote killed candidate -> False | active_pid unchanged = True | candidate reaped = True
after rollback advance(104): P/read = accepted | interval [96, 98]
records = (('P', 'read', b'reading-payload', 96, 98),)
prepared retry candidate pid = 731
retry promote -> True | active_pid changed = True | old worker reaped = True
new process submit P/after -> accepted
final records = (('P', 'read', b'reading-payload', 96, 98), ('P', 'after', b'after-switch', 104, 106))
close idempotent; active (new) worker reaped = True
independent sqlite rows = [('P', 'read', b'reading-payload', 96, 98), ('P', 'after', b'after-switch', 104, 106)]
```

How to read it:

1. **Failure is a normal return, not a broken instance.** The killed candidate is reaped inside `promote`; `False` means "stay on the old generation". The control object is still fully usable and `prepare_replacement()` starts a fresh candidate.
2. **The return endpoint does not move on rollback.** The original probe's socket belongs to the active worker and keeps receiving at its ephemeral port; the peer's reply to the recorded source is consumed by the next `advance`, with the original four-point constraints and interval math unchanged.
3. **Takeover transfers the whole running instance.** On success the candidate receives the boundary state and the live socket descriptors; the old worker exits only after the candidate confirmed the handover, and `active_pid` switches atomically from the caller's perspective. Calibrations, identities, counters and committed rows continue; the new process proves it by admitting `P/after` at once with the transferred calibration and by reading the same SQLite file.

The full acceptance scenario from the rolling task brief is in `test_rolling.py`: the four-peer tick-100/104 setup, the first candidate killed in `permit` while `S`'s original-endpoint replies (900, 901) complete `S/rollback` `[95,99]` and `S/after_failure` `[97,101]` with no extra S probe and R taking the freed slot; the second candidate carrying `Q`'s (500, 501) reply across the switch and delivering `Q/queued`/`Q/joined`/`Q/before_switch` as `[99,102]`/`[102,105]`/`[103,106]` in order; `P/after_switch` admitted immediately as `[104,106]`; R's (702, 703) reply hitting the exact timeout boundary and being discarded, then the fresh probe answered (705, 706) yielding the single `R/late` row `[102,102]`; the nine exact rows read by an independent connection after close; and a separate instance emitting 63 probes before the switch with only the 64th allowed afterwards (cumulative quota shared). Run it with:

```sh
python3 -B -m unittest test_rolling -v
```

## Shared-tick cohorts for downstream delivery

The intake proves each event's own freshness. A downstream round needs a
stronger property: one local tick that every requested device can cover, so
all of their readings describe the same instant. `CohortReader` provides that
view over the same SQLite file and `purge_before` retires old rows.

* `CohortReader(path)` opens the existing `MultiPeerIntake` database file; it
  can be open at the same time as the collector and as another reader. A
  process may interleave any number of connections but should keep at most two
  readers, each with at most one delivery in progress. Calls are synchronous;
  pause between calls freely (no threads are required).
* `reader.select(peers, start, end)` takes 1–16 distinct peer names in the
  caller's delivery order and `start <= end` (ticks in `[0, 10**12]`). It picks
  the smallest integer `cut` in `[start, end]` that lies inside the union of
  committed closed intervals `[earliest, latest]` of *every* requested peer (a
  per-device hull is not enough: gaps between its rows are not covered). For
  each peer it then takes the reading covering `cut` whose `event_id` is
  smallest in Python string order — never the SQLite rowid order. It returns
  `(cut, ((peer, event_id, length), ...))` with `length` the payload's byte
  size, or `None` when no such tick exists. `None` has no delivery side effect,
  so the same reader may be retried after the collector appends more rows.
  A successful selection freezes the reader: later `select` calls raise
  `RuntimeError` and a new round needs a new object.
* `reader.pull(limit)` returns `(peer, event_id, offset, data)`: up to `limit`
  (1–16384) contiguous **raw** bytes of the current member starting at its
  confirmed offset. A block never spans members, `data` is `bytes` and is only
  empty when the member itself is empty (zero-byte members appear in the
  selection but are skipped when reading). It returns `None` only once every
  member's bytes are confirmed. Bytes count as delivered only after
  `reader.ack(n)` confirms the first `n` (0–block length) bytes of the most
  recently returned block; pulling again without an `ack` re-reads the same
  unacknowledged offset, and after a short `ack` the next pull starts at the
  confirmed offset without skipping or repeating bytes. `ack` raises
  `RuntimeError` when no block is awaiting confirmation. Using either method
  before a successful selection, or after `close()`, raises `RuntimeError`;
  invalid arguments raise `ValueError` and change nothing. Underlying read
  errors propagate without advancing the offset or replacing the pending
  block. `close()` is idempotent, abandons unconfirmed delivery and releases
  the reader's private staging.
* `purge_before(path, tick)` deletes, on its own connection in one transaction,
  every committed row whose `latest < tick` and returns the number of rows
  removed. Rows with `latest == tick` stay and later intake keeps the original
  admission rules. It can run while another reader is paused: a reader that
  already selected keeps delivering its original bytes from a private snapshot
  spool even after the rows are gone, while `MultiPeerIntake.records()` and new
  readers see only surviving rows and later writes. Two readers never advance
  each other's offsets.
* Staging is bounded. A cohort is held in memory only below 128 KiB; larger
  cohorts are spooled to an unnamed temporary file (served with `os.pread`) and
  released when reading finishes or the reader closes, so the spool never
  exceeds the selected cohort's total bytes. With sixteen 64 KiB payloads the
  whole select-and-consume cycle adds under 640 KiB of Python heap
  (`tracemalloc`).

### Minimal runnable example

`cohort_example.py` uses real rows in a temporary SQLite database (the module
seeds each peer's calibration with one exact sample so the intervals are
deterministic). It shows a window with no shared tick, a retry on the same
reader, a short acknowledgement, and a purge that happens mid-delivery:

```python
from clock_gate import CohortReader, purge_before

reader = CohortReader(path)
reader.select(['P', 'Q'], 90, 97)          # -> None: no shared tick yet
reader.select(['P', 'Q'], 90, 120)         # -> (98, (('P', 'e1', 12), ('Q', 'e0', 12)))

print(reader.pull(4))                      # ('P', 'e1', 0, b'P-e1')
reader.ack(2)                              # confirm only two bytes
print(reader.pull(4))                      # ('P', 'e1', 2, b'e1-p')
reader.ack(4)
print(reader.pull(100))                    # ('P', 'e1', 6, b'ayload')
reader.ack(6)

purge_before(path, 104)                    # deletes all three rows above
print(reader.pull(100))                    # ('Q', 'e0', 0, b'Q-e0-payload')
reader.ack(12)
print(reader.pull(100))                    # None: cohort fully confirmed
reader.close()
```

Run it:

```sh
python3 -B cohort_example.py
```

Output:

```text
window ending at 97 -> None
retry after intake -> (98, (('P', 'e1', 12), ('Q', 'e0', 12)))
pull  -> ('P', 'e1', 0, b'P-e1')
resume at 2 -> ('P', 'e1', 2, b'e1-p')
rest of P/e1 -> ('P', 'e1', 6, b'ayload')
first of Q/e0 -> ('Q', 'e0', 0, b'Q-e0-payload')
purged rows -> 3
still deliverable -> ('Q', 'e0', 0, b'Q-e0-payload')
done -> None
```

The acceptance tests for this interface are in `test_cohort.py`: the opening
`P/e0=[92,97]` / `Q/e0=[98,103]` retry, smallest shared tick, `event_id` string
order, short acks, purge during a paused delivery, two independent readers, and
the sixteen-full-payload heap budget.

## Independent incident archive on three media

After an equipment accident the duty side needs evidence that can be recovered
**without the original SQLite database**, from a separately saved receipt,
while any one of three independent media may be offline or return bad blocks.
`incident_archive.py` adds this sealing and targeted forensic query layer on
top of the existing `accepted` table; `MultiPeerIntake` and `CohortReader`
contracts are unchanged.

* `seal_incident(path, peers, start, end, media) -> (catalog, receipt)` opens
  `path` (a `MultiPeerIntake` SQLite library) in one explicit read
  transaction, so every selected row comes from one committed snapshot even if
  another connection commits while the first media writes are in flight.
  `peers` is 1–16 distinct names following the repository's 1–64 character name
  rule; ticks use the same `[0, 10**12]` rule and `start <= end`. It seals, in
  that one view, every row of the listed peers whose closed interval
  `[earliest, latest]` intersects the closed seal range (`earliest <= end AND
  latest >= start`, endpoint contact included). Full `(peer, event_id)`, the
  original endpoints and the untruncated payload are preserved; endpoints are
  never clipped to the seal range. At most 512 rows and 64 KiB per payload;
  empty payloads, peers with no hits and an entirely empty range are all legal.
  Invalid arguments or the row cap raise `ValueError` **before** media writes.
* `catalog` is a self-describing UTF-8 JSON `bytes` document of at most
  2 MiB: the seal range and peer/media names, every source row's identity,
  original endpoints, length and stream offset, and the SHA-256 of every
  8192-byte logical block. `receipt` is the lowercase SHA-256 hex digest of the
  whole catalog; the duty side saves the catalog and the receipt independently
  and trusts the receipt. Catalog and receipt are returned only after every
  media `put` has completed; a media write failure propagates `OSError` and
  that media set can be discarded and redone with a fresh set.
* `media` maps exactly three distinct media names (same name rule) to objects
  with `put(key, data)` and `get(key) -> bytes`; keys are non-empty strings,
  objects are non-empty `bytes` of at most 8192 bytes, and every object in one
  archive uses a fresh key. Missing/offline objects make `get` raise `OSError`
  or `KeyError`; a bad-block medium may return arbitrary bytes up to 8192.
  `DirectoryMedia(directory)` is a small file-backed reference implementation
  (one file per object, keys base64-quoted) that can be reopened in another
  process; callers may supply any compliant media objects.

### Layout, capacity and query cost

The selected original payloads are concatenated in Python string order of
`(peer, event_id)` and cut from byte zero into 8192-byte logical blocks (the
last may be short); let the block count be `M` (`M = 0` for an empty body).
Each block is written as two raw hash-verified replicas on a balanced cycle of
media pairs `(M1,M2)`, `(M1,M3)`, `(M2,M3)` by `block_index mod 3`. The two
copies of a block always live on different media and the copy counts balance
to at most `ceil(2M/3)` objects per medium, hence each medium writes at most
`ceil(2M/3) * 8192` bytes and the three media write `2 * N <= 2 * M * 8192`
bytes in total (`N` is the concatenated body length). The same bounds hold for
`M = 0` (no objects) and `M = 1` (two copies on the first pair). Any one
medium being down or corrupt leaves at least one SHA-256-verified replica of
every block.

`IncidentArchive(catalog, receipt, media)` first checks the receipt against
`hashlib.sha256(catalog)` and strictly parses the catalog; a digest mismatch or
invalid catalog raises `ValueError` and **no medium is read**. It never reads
media in the constructor and never opens the source database.

`archive.query(peer, start, end) -> (status, rows)` validates that `peer` is
one of the sealed peers and that `[start, end]` is fully inside the sealed
range; otherwise it raises `ValueError` without touching media. It then
requests all of that peer's rows intersecting the query's closed interval
(including exact endpoint contact). If the trusted catalog proves there are no
matches it returns `('ok', ())` with no media read; matches consisting only of
zero-byte payloads likewise return without media reads. Otherwise it fetches
only the `K` distinct logical blocks touched by the matching non-empty
payloads, sharing blocks within the query, trying the second replica only when
the first is missing or fails length/hash verification. Every block needs at
most two `get` calls, so the bytes returned by media in one query are at most
`2 * K * 8192` (the acceptance bound is `3 * K * 8192`, counting bad bytes and
retries). When every requested row can be verified it returns
`('ok', ((peer, event_id, payload, earliest, latest), ...))` ordered by Python
`event_id` string order. If any declared match cannot be verified it returns
`('unavailable', ())` — never a suspected partial result. Queries are
stateless: after a failed query, restoring the media and calling `query` again
on the **same** reader succeeds.

### Minimal runnable example

`incident_archive_example.py` is the complete runnable script
(`python3 -B incident_archive_example.py`); the compact core is:

```python
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, MultiPeerIntake, Sample
from incident_archive import DirectoryMedia, IncidentArchive, seal_incident


class ToggleMedia:
    """A file-backed medium whose get can be switched offline."""

    def __init__(self, inner):
        self.inner = inner
        self.offline = False

    def put(self, key, data):
        return self.inner.put(key, data)

    def get(self, key):
        if self.offline:
            raise OSError('medium offline')
        return self.inner.get(key)


with TemporaryDirectory() as tmp:
    root = Path(tmp)
    db = root / 'incident.db'
    wal = sqlite3.connect(db)
    wal.execute('PRAGMA journal_mode=WAL')
    wal.close()

    intake = MultiPeerIntake(
        db, {'P': ('127.0.0.1', 33001)}, bind_host='127.0.0.1',
        lifetime=10 ** 9, max_age=20, probe_timeout=1000)
    calibration = Calibration(10 ** 9)
    calibration.observe(Sample(0, 0, 0, 0))  # remote t -> exact local [t, t]
    intake._calibrations['P'] = calibration
    intake.submit('P', 'cross', 100, b'x' * 9000, 10 ** 12, 100)
    intake.submit('P', 'zero', 100, b'', 10 ** 12, 100)
    intake.close()

    dirs = [root / f'media-{i}' for i in range(3)]
    media = {name: DirectoryMedia(directory)
             for name, directory in zip(('M1', 'M2', 'M3'), dirs)}

    catalog, receipt = seal_incident(db, ['P'], 95, 110, media)

    # Save the catalog and the independently trusted receipt separately.
    (root / 'catalog.bin').write_bytes(catalog)
    (root / 'receipt.txt').write_text(receipt)

    # Remove the source SQLite library and rebuild the reader from the
    # saved catalog/receipt plus the three media directories.
    db.unlink()
    saved_catalog = (root / 'catalog.bin').read_bytes()
    saved_receipt = (root / 'receipt.txt').read_text()
    live_media = {name: ToggleMedia(DirectoryMedia(directory))
                  for name, directory in zip(('M1', 'M2', 'M3'), dirs)}
    archive = IncidentArchive(saved_catalog, saved_receipt, live_media)

    status, rows = archive.query('P', 100, 100)
    print(status, [(event_id, len(payload))
                   for _peer, event_id, payload, _lo, _hi in rows])

    # All media unavailable: a matching query is explicitly unavailable...
    for medium in live_media.values():
        medium.offline = True
    print(archive.query('P', 100, 100))

    # ...and the same reader retries successfully after recovery.
    for medium in live_media.values():
        medium.offline = False
    status, rows = archive.query('P', 100, 100)
    print(status, [(event_id, len(payload))
                   for _peer, event_id, payload, _lo, _hi in rows])
```

Output (the receipt and the random archive key differ per seal; the row
sizes are deterministic):

```text
ok [('cross', 9000), ('zero', 0)]
('unavailable', ())
ok [('cross', 9000), ('zero', 0)]
```

Handling `unavailable`: treat it as "evidence is not currently provable", not as
"no evidence". Keep the same catalog/receipt/reader, restore the affected
media (or replace a suspect medium set from its redundant copies) and retry
`query`; a later `ok` carries the complete verified rows, while an `ok` with
`()` from a trusted catalog means the range genuinely has no matching row and
required no media read. A `ValueError` from construction means the catalog or
its receipt is wrong/tampered and must not be acted on; a `ValueError` from
`query` means the peer/range is outside the sealed scope.

### Offline repair when one medium is retired

When one of the three sealed media is permanently retired (and the source
SQLite is already gone), `repair_incident(catalog, receipt, media, *, retired,
spare, slots)` restores single-medium fault tolerance offline.  It never opens
the source database, never re-seals and never rewrites or deletes an old
object: every `put` uses a fresh `{archive}.r{repair}.b{block}` key, so the
original catalog and directories stay untouched and the retired medium is
never addressed (the repair `media` mapping contains only the two survivors
and the spare).

* Every old replica named by the catalog is re-checked on the two survivors by
  its catalog block length and SHA-256 — an online medium is never assumed to
  hold a good copy.  If a logical block has no verifiable replica on either
  survivor the result is `('unrecoverable', None, None)` with **zero** `put`
  calls.  Blocks still holding two good copies need no write; each block left
  with one good copy gets exactly one additional replica on a *different*
  medium.
* `slots` maps each of the three valid media names to an append quota, an
  integer in `[0, 4096]` (booleans rejected).  Every `put` attempt — failed or
  not — consumes one quota on its target medium and every object is still
  1–8192 bytes.  If no quota-feasible overall assignment exists the result is
  `('no_capacity', None, None)` again with zero `put` calls; survivor quota
  counts, so a zero spare quota still succeeds when the two survivors can host
  every needed replica.  A valid zero-block archive repairs successfully under
  all-zero quotas.
* On success the return is `('ok', layout, layout_receipt)`.  `layout` is a
  separate receipted JSON `bytes` document of at most 4 MiB holding only
  locating/verification metadata (no payloads), bound to the archive id and to
  the original catalog receipt; `layout_receipt` is its lowercase SHA-256 hex
  digest, saved independently like the catalog receipt.  A media `put` failure
  raises `OSError`, delivers no layout/receipt and leaves old evidence intact;
  already written new keys remain unpublished orphans and a retry starts a
  fresh repair id.
* A full 4096-block repair stays under 8 MiB of new Python heap measured by
  `tracemalloc`: block bytes are verified and released one block at a time and
  no temporary body copy is written.

The next shift opens `IncidentArchive(catalog, receipt, media, repair=(layout,
layout_receipt))`.  Construction verifies **both** trusted receipts (catalog
and layout), checks the layout's binding to this exact archive, its media set
(two catalog survivors plus the spare) and every referenced key, and still
reads no medium; any mismatch raises `ValueError`.  Queries keep the original
closed-interval semantics, ordering and scope limits, never route to the
retired medium, and re-verify every recovered block against the original
catalog hashes — `get()` bytes are never trusted directly.  Any one of the
three valid media being fully offline, or any one old/new object returning bad
bytes, still delivers every catalog row; beyond that envelope a non-empty
match returns `('unavailable', ())`, never partial rows, and the same reader
retries after the media recover.  The per-query read budget stays at
`3 * K * 8192` returned bytes over the `K` touched logical blocks, including
bad bytes and retries; empty matches and zero-byte-only matches read nothing.

`incident_repair_example.py` is a complete runnable script
(`python3 -B incident_repair_example.py`); the compact core is:

```python
from incident_archive import DirectoryMedia, IncidentArchive, repair_incident

# catalog/catalog_receipt come from the original seal_incident and are trusted
# independently; medium C and the source SQLite have both been removed.
repair_media = {
    'A': DirectoryMedia(root / 'orig-A'),
    'B': DirectoryMedia(root / 'orig-B'),
    'D': DirectoryMedia(root / 'spare-D'),   # empty spare
}
status, layout, layout_receipt = repair_incident(
    catalog, catalog_receipt, repair_media,
    retired='C', spare='D', slots={'A': 2, 'B': 2, 'D': 4})
if status == 'unrecoverable':
    ...   # a block has no verifiable survivor copy; nothing was written
if status == 'no_capacity':
    ...   # quotas too small; raise them and retry, nothing was written
assert status == 'ok'

# The query process trusts two receipts: the catalog receipt and the layout
# receipt.  Construction rejects any mismatch before a single medium is read.
archive = IncidentArchive(
    catalog, catalog_receipt, query_media,
    repair=(layout, layout_receipt))
status, rows = archive.query('P', 10, 10)
```

The repair acceptance suite is `test_incident_repair.py` (run
`python3 -B -m unittest test_incident_repair`): the six one-block-row scenario
with two specifically corrupted survivor copies and exact quotas, every
per-medium down/bad-block fault matrix afterwards with per-query read budgets,
the old layout's failure versus the repaired delivery, `unrecoverable` and
`no_capacity` with zero writes, a mid-write `OSError` with the legacy archive
still intact, cross-archive/tampered layout rejection with zero media reads,
all-media-down `unavailable` with same-reader recovery, argument validation,
and the 512-row/4096-block disk-backed repair measured under `tracemalloc`
with a one-row narrow query while one survivor is offline.

The caller acceptance suite is `test_incident_archive.py`: the WAL snapshot
race with a mid-write commit, source-DB removal and independent rebuild,
exact identities/endpoints/bytes (cross-boundary payload, `latest == 100`
contact and a zero-byte row, non-matching large neighbours, archive-end short
payload), all six per-medium down/bad-block repeats with per-query byte caps,
write-volume accounting against the `ceil(2M/3)` / `2M` bounds, all-media-down
empty-match versus `unavailable` and same-reader recovery, catalog tamper and
out-of-scope rejection with zero media reads, mid-write `OSError` and redo on
a fresh media set, the `M = 0`/`M = 1` limits, input/cap validation, and the
512 full-payload streaming seal measured under `tracemalloc` at about 1.8 MiB
new peak (limit 4 MiB) with the exact capacity totals. Run it with the same
unittest command above.

## Resumable SQLite mirror for inspection

`replica_refresh.py` replaces the inspection patrol's direct reads of the live
`MultiPeerIntake` database with an independent SQLite mirror. The mirror stays
usable between refreshes from its last activated copy; during a refresh the
target keeps serving the previous complete version and only switches when the
ordered final page is committed. The source and target are separate databases
and the target never opens the source path, so moving the source directory
away cannot block a target that has already received its pages. Python 3.9+
and the standard library only.

* `ReplicaSource(path, refresh_id)` drives one refresh of an existing WAL-mode
  `MultiPeerIntake` library (its `accepted` table). `refresh_id` is a 1–64
  character caller-chosen id; every new refresh uses a new id, while
  reconstructing the source (or target) with the same id continues the durable
  refresh instead of starting over. Each database serves one refresh at a
  time; a different id opened while the previous refresh is unfinished raises
  `RuntimeError`. `close()` is idempotent and only releases connections — it
  never cancels the refresh. Between calls the source intake may keep
  ingesting, `purge_before` deleting, and its instance closing and reopening.
* `source.pull(limit)` takes a non-bool integer `limit` in `[1, 16]` and
  returns a page `(refresh_id, page_no, changes, fence)` with `page_no`
  contiguous from 1. Ordinary pages have `fence=None` and a non-empty tuple of
  at most `limit` changes, each `('put', peer, event_id, payload, earliest,
  latest)` or `('delete', peer, event_id)`; the final page has empty `changes`
  and the `fence` returned by `freeze()`. The first pull with committed rows
  starts actual delivery at the Python `(peer, event_id)`-minimum row —
  prefetch is material and its pages need not share one commit view. Rows that
  existed and stayed unchanged since the refresh start are delivered once in
  prefetch and are not resent in correction pages. When the prefetch scan is
  exhausted `pull` returns `None`; calling `freeze()` before that raises
  `RuntimeError`.
* `source.freeze()` fixes the complete committed `accepted` view at the call
  instant into the source-side auxiliary state (a small sidecar SQLite file
  inside the source directory) and returns a stable non-empty `fence` of at
  most 64 characters. Retrying `freeze()`, even after source changes or an
  object rebuild, returns the same fence. Post-freeze purges and inserts never
  alter this delivery. Subsequent `pull` calls emit the necessary correction
  pages — puts for frozen rows never prefetched or delivered with different
  bytes/intervals (including keys landing before the scanned cursor), deletes
  for prefetched keys absent from the freeze — followed by the final page.
* The source allows exactly one unacknowledged page. `source.ack(page_no)`
  advances only for the pending page; re-acknowledging the most recently
  confirmed page — or any other unexpected page number — is a no-op that never
  advances the window. Re-pulling the pending page with the original `limit`
  — also across closing and rebuilding the object — returns the exact same
  page; a different `limit` raises `ValueError`. After the final page is
  acknowledged `pull` returns `None` and a new refresh id may start.
* `ReplicaTarget(path, refresh_id)` persists every received page together
  with its progress in its own database. `target.receive(page)` validates the
  refresh id, strict page shape and contiguous sequence and returns the
  actual `page_no`. A re-delivery of the most recent received identical page
  (including after reopening the target) returns the same page number without
  reapplying; the same page number with different content, a gap/skip, a
  stale page, a wrong refresh id, or a new page after completion all raise
  `ValueError` without changing progress or the readable copy. Changes apply
  in page order to a per-refresh staging build that starts from the logical
  empty set — the activated old version is never part of the build; a delete
  on a missing key is a no-op.
* Receiving the ordered final page applies its (empty) changes and switches
  the activated row set and current pointer to the complete staging copy in
  **one** transaction. A lost final receipt is recovered by replaying the same
  final page: the target answers with the same page number and neither rolls
  back nor switches twice.
* `read_replica(path)` is an independent third-connection entry point returning
  `None` when no copy has been activated, or `(refresh_id, fence, rows)` where
  `rows` is the original `records()` row tuples
  `(peer, event_id, payload, earliest, latest)` sorted by Python
  `(peer, event_id)`. Its short read transaction sees either the old complete
  version or the new one, never a mix, including across object rebuilds.
* Source reads of `accepted` use call-local connections and never hold a read
  view across an API call, so an independent
  `PRAGMA wal_checkpoint(TRUNCATE)` is never blocked. With at most 512 source
  rows, 64 KiB payloads and the stated change budget, the auxiliary state stays
  small: in the paused no-change prefetch measurement (24 full rows,
  `limit=1`, page out but unacknowledged, checkpoint taken at the pause) the
  source directory grows by about 100 KiB, inside the
  `256 KiB + latest page raw payload bytes` bound.

### Minimal runnable example

`replica_example.py` is the complete script (`python3 -B replica_example.py`);
the compact core below is also runnable as a standalone file with the project
on `sys.path`. It shows the lost-ack recovery, the exact moment to freeze, and
the moment the new copy becomes visible:

```python
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, MultiPeerIntake, Sample, purge_before
from replica_refresh import ReplicaSource, ReplicaTarget, read_replica


def calibrated_intake(path):
    intake = MultiPeerIntake(
        path, {'P': ('127.0.0.1', 33077)}, bind_host='127.0.0.1',
        lifetime=10 ** 9, max_age=20, probe_timeout=1000)
    cal = Calibration(10 ** 9)
    cal.observe(Sample(0, 0, 0, 0))  # remote tick t -> exact local [t, t]
    intake._calibrations['P'] = cal
    return intake


def deliver(src, dst, limit):
    frozen = False
    while True:
        page = src.pull(limit)
        if page is None:
            if not frozen:
                src.freeze()
                frozen = True
                continue
            return
        dst.receive(page)
        src.ack(page[1])
        if page[3] is not None:
            return


with TemporaryDirectory() as tmp:
    root = Path(tmp)
    src_db = root / 'source' / 'intake.db'
    dst_db = root / 'target' / 'mirror.db'
    src_db.parent.mkdir()
    dst_db.parent.mkdir()
    sqlite3.connect(src_db).execute('PRAGMA journal_mode=WAL').close()

    intake = calibrated_intake(src_db)
    for eid, tick, payload in [('a', 100, b'old-a'),
                               ('m', 100, b'old-m'),
                               ('z', 200, b'z-stable')]:
        assert intake.submit('P', eid, tick, payload, 10 ** 12, tick) == 'accepted'
    intake.close()

    # The already deployed previous version.
    old_src, old_dst = ReplicaSource(src_db, 'v1'), ReplicaTarget(dst_db, 'v1')
    deliver(old_src, old_dst, 16)
    old_src.close()
    old_dst.close()
    print('previous version keys:', [r[1] for r in read_replica(dst_db)[2]])

    # New refresh, one row per page. The first pull starts at the Python-min
    # key immediately -- no wait for the freeze.
    rid = 'v2'
    src, dst = ReplicaSource(src_db, rid), ReplicaTarget(dst_db, rid)
    page1 = src.pull(1)
    print('first page key:', page1[2][0][1], page1[2][0][2])
    dst.receive(page1)
    print('visible after normal page:', read_replica(dst_db)[0])

    # Ack lost after the target committed: close and reopen BOTH ends with the
    # same refresh id; the unacked page is byte-identical and replay is free.
    src.close()
    dst.close()
    src, dst = ReplicaSource(src_db, rid), ReplicaTarget(dst_db, rid)
    assert src.pull(1) == page1
    assert dst.receive(page1) == 1
    src.ack(1)

    # Source keeps working between calls: purge old a/m, then a fresh
    # MultiPeerIntake instance re-admits P/a with new bytes/interval and P/0
    # which sorts before the already scanned P/a.
    print('purge count:', purge_before(src_db, 101))
    intake = calibrated_intake(src_db)
    assert intake.submit('P', 'a', 300, b'new-a', 10 ** 12, 300) == 'accepted'
    assert intake.submit('P', '0', 900, b'zero', 10 ** 12, 900) == 'accepted'
    intake.close()
    ck = sqlite3.connect(src_db)
    ck.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    ck.close()

    page2 = src.pull(1)              # unchanged P/z, prefetched once
    dst.receive(page2)
    src.ack(2)
    assert src.pull(1) is None       # prefetch exhausted: freeze is now legal
    fence = src.freeze()
    print('fence:', fence)

    # Correction pages reconcile the frozen view; the final page carries fence.
    final = None
    while True:
        page = src.pull(1)
        if page is None:
            break
        if page[3] is not None:
            final = page
            break
        dst.receive(page)
        src.ack(page[1])
    print('visible before final:', read_replica(dst_db)[0])
    dst.receive(final)               # one transaction: switch to the new copy
    snap = read_replica(dst_db)
    print('new version:', snap[0],
          [(r[1], r[2], r[3], r[4]) for r in snap[2]])

    # Final acknowledgement lost too: reopen both ends and replay the
    # unacked final page; the target returns the same page number and the
    # activated version is unchanged.
    src.close()
    dst.close()
    src, dst = ReplicaSource(src_db, rid), ReplicaTarget(dst_db, rid)
    assert src.pull(1) == final
    assert dst.receive(final) == final[1]
    src.ack(final[1])
    print('after final-receipt recovery:',
          [(r[1], r[2], r[3], r[4]) for r in read_replica(dst_db)[2]])
```

Output (the fence is content-derived and stable across runs; temp paths are
not printed):

```text
previous version keys: ['a', 'm', 'z']
first page key: P a
visible after normal page: v1
purge count: 2
fence: fence-adff95cba5d7078409fe9a6b025221dfcdd3144fa973e5
visible before final: v1
new version: v2 [('0', b'zero', 900, 900), ('a', b'new-a', 300, 300), ('z', b'z-stable', 200, 200)]
after final-receipt recovery: [('0', b'zero', 900, 900), ('a', b'new-a', 300, 300), ('z', b'z-stable', 200, 200)]
```

How to read it:

1. **Prefetch starts immediately.** The first `pull(1)` returns the Python-min
   key `P/a` even though the freeze has not happened; those pages are build
   material from evolving commit views, which is why a later changed `P/a` is
   reconciled by a correction put.
2. **Freeze is the delivery point.** `freeze()` is legal only after a `pull`
   returned `None` (scan exhausted). It pins the exact committed rows/bytes at
   that call; the post-freeze purge and `P/post` write in the full acceptance
   scenario cannot change the stream.
3. **The reader switches once, at the final page.** Normal pages only build the
   per-refresh staging copy; `read_replica` still returns `v1` up to (but not
   including) the ordered final `receive`. The final page commits the staging
   replacement and the current pointer together.
4. **Receipt loss is a replay, not a rebuild.** The unacked page is stored
   verbatim on the source side and re-pulled identically after reopening; the
   target dedupes its last received page. The same recovery works for the
   final page after activation.

The full caller acceptance scenario from the task brief is in
`test_replica_refresh.py`: the `P/a, P/m, P/z` previous version; the `limit=1`
`P/a` pause with close/reopen, identical replay, tampered/skip/stale/wrong-id
rejections and the old version still readable; the two purge counts (2 and 2),
the new `MultiPeerIntake` re-admission of changed `P/a` plus the
before-cursor `P/0` and the independent checkpoint; the frozen exact set
`{P/0, new P/a, P/z}` after post-freeze cleanup of new `P/a`/`P/z` and the
`P/post` write; the source-directory move while the final page is received;
the final-receipt-loss replay and stable read; the target validation matrix;
sequential refreshes on one mirror; the one-refresh guard; and the 24 full
64 KiB rows / `limit=1` pause measurement (growth about 100 KiB against the
`256 KiB + 64 KiB` bound with byte-identical re-pull). Run it with:

```sh
python3 -B -m unittest test_replica_refresh -v
```

The existing `test_multi_peer.py`, `test_rolling.py`, `test_cohort.py`,
`test_incident_archive.py` and `test_clock_gate.py` suites remain green
unchanged; the feature is additive (`replica_refresh.py`,
`replica_example.py`, `test_replica_refresh.py`) and does not modify the
intake, purge, cohort or archive paths.
