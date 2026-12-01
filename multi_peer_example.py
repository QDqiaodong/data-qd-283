"""Minimal runnable MultiPeerIntake walkthrough (real loopback UDP, manual ticks).

Run from the project directory:

    python3 -B multi_peer_example.py

It shows how to advance the integer tick, how ``pending``/``deadline``/
``accepted`` are decided, and why a reply that arrives after its request
timed out can never be attributed to the next probe.
"""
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
