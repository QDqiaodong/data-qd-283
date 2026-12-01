# Clock-calibrated event intake

`probe` and `reply` exchange timestamps across a connected datagram socket. Given local send and receive plus remote receive and send timestamps, `Calibration` bounds remote-minus-local offset without assuming symmetric transit. It intersects the intervals from recent samples, expires old observations and invalidates calibration if a new interval contradicts the current one.

`Collector.ingest` translates each remote timestamp to a local interval. It stores an event and the resulting interval in SQLite only if every possible local timestamp lies in the configured freshness window. An uncertain event can be kept and retried by the caller after new observations. A known old or future event and uncalibrated events are reported separately. `records` reads admitted payloads and their bounds.

Use one trusted peer with one exchange in flight, an agreed integer tick unit, a stable offset over the calibration lifetime and a nondecreasing local clock. Absolute monotonic timestamps from different machines may use different origins. Time synchronization, clock drift compensation and duplicate suppression are outside the baseline. The demo exchanges real local datagrams using synthetic tick values and writes a temporary database.

Python 3.9+ with POSIX socket pairs and the standard library. No packages to install.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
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
