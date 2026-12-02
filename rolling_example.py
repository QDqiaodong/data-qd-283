"""Minimal RollingIntake walkthrough: candidate death, rollback, retry.

Run from the project directory:

    python3 -B rolling_example.py

It uses one real loopback UDP peer, manual ticks and a temporary SQLite
database.  The first candidate is killed inside the authorization hook (the
way a deployment system might terminate it at the last moment); promote
returns False and the original worker keeps serving the probe still bound to
the original endpoint.  The duty operator then answers that original
exchange and retries with a fresh candidate, which takes over and keeps the
calibration and the SQLite history.
"""
import os
import signal
import socket
import sqlite3
import time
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


def main():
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

        # Tick 100: submit one reading; advance sends the original probe from
        # an ephemeral return endpoint that stays owned by the active worker.
        print('submit P/read ->',
              ri.submit('P', 'read', 300, b'reading-payload',
                        10 ** 12, now=100))
        ri.advance(100)
        request, source = peer_sock.recvfrom(65535)
        print('peer received the original probe; return port =', source[1])

        # --- First replacement: the candidate is killed at authorization. ---
        candidate = ri.prepare_replacement()
        print('prepared candidate pid =', candidate,
              '| active still =', ri.active_pid)

        def killed_at_authorization(pid):
            # The deployment system terminates the candidate during the
            # final permit callback; the callback still returns True.
            os.kill(pid, signal.SIGKILL)
            time.sleep(0.1)
            return True

        switched = ri.promote(candidate, permit=killed_at_authorization)
        print('promote killed candidate ->', switched,
              '| active_pid unchanged =', ri.active_pid == old_pid,
              '| candidate reaped =', wait_gone(candidate))

        # --- Rollback path: the OLD worker still owns the original endpoint.
        # Answer the very first probe on its recorded source address.
        peer_sock.sendto(make_probe_reply(request, 304, 306), source)
        ri.advance(104)  # Sample(100, 304, 306, 104) -> offset [202, 204]
        print('after rollback advance(104): P/read =', ri.status('P', 'read'),
              '| interval [96, 98]')
        print('records =', ri.records())

        # --- Retry: a fresh candidate is authorized and takes over. ----------
        second = ri.prepare_replacement()
        print('prepared retry candidate pid =', second)
        switched = ri.promote(second)  # no permit callback => authorized
        print('retry promote ->', switched,
              '| active_pid changed =', ri.active_pid == second,
              '| old worker reaped =', wait_gone(old_pid))

        # The transferred P calibration (offset [202, 204]) admits a new
        # observation immediately in the NEW process: remote 308 maps to
        # local [104, 106] at tick 108.
        print('new process submit P/after ->',
              ri.submit('P', 'after', 308, b'after-switch',
                        10 ** 12, now=108))
        ri.advance(108)
        print('final records =', ri.records())

        ri.close()
        print('close idempotent; active (new) worker reaped =',
              wait_gone(second))

        # Committed content survives in the SQLite file, readable by a
        # completely independent connection.
        with sqlite3.connect(db_path) as db:
            rows = db.execute(
                'SELECT peer, event_id, payload, earliest, latest '
                'FROM accepted ORDER BY rowid').fetchall()
        print('independent sqlite rows =', rows)

    peer_sock.close()


if __name__ == '__main__':
    main()
