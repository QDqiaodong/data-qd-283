"""Minimal runnable example for CohortReader and purge_before.

Two devices report interleaved remote ticks.  The example shows that
individually fresh readings may still lack a shared local tick, retries the
selection on the same reader after new intake, resumes after a short
acknowledgement, and finally purges old rows while the reader is paused --
after which the reader still delivers the original bytes it already selected.
"""
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, CohortReader, MultiPeerIntake, Sample, purge_before


def calibrated(path, peers, width=5):
    """Build an intake whose calibration maps remote ``t`` to ``[t, t+width]``."""
    intake = MultiPeerIntake(
        path,
        {name: ('127.0.0.1', 20000 + index) for index, name in enumerate(peers)},
        bind_host='127.0.0.1', lifetime=10 ** 9, max_age=20,
        probe_timeout=1000)
    for peer in peers:
        calibration = Calibration(10 ** 9)
        calibration.observe(Sample(0, 0, 0, width))
        intake._calibrations[peer] = calibration
    return intake


def main():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / 'cohort.db'
        intake = calibrated(path, ['P', 'Q'])
        intake.submit('P', 'e0', 92, b'P-e0-payload', 10 ** 12, 100)
        intake.submit('Q', 'e0', 98, b'Q-e0-payload', 10 ** 12, 105)
        intake.submit('P', 'e1', 98, b'P-e1-payload', 10 ** 12, 105)

        reader = CohortReader(path)
        # P covers [92,97] and [98,103]; Q covers [98,103].  A window ending at
        # 97 has no shared tick, so the selection returns None and has no side
        # effects.  The same reader can be retried once new rows exist.
        print('window ending at 97 ->', reader.select(['P', 'Q'], 90, 97))
        print('retry after intake ->', reader.select(['P', 'Q'], 90, 120))

        print('pull  ->', reader.pull(4))
        reader.ack(2)  # confirm only two of the four bytes
        print('resume at 2 ->', reader.pull(4))
        reader.ack(4)
        print('rest of P/e1 ->', reader.pull(100))
        reader.ack(6)
        print('first of Q/e0 ->', reader.pull(100))

        # P/e0, P/e1 and Q/e0 all have latest < 104, so all three rows go.
        print('purged rows ->', purge_before(path, 104))
        # The selected Q/e0 block is still unacknowledged and is re-served from
        # the reader's private spool even though its database row is gone.
        print('still deliverable ->', reader.pull(100))
        reader.ack(12)
        print('done ->', reader.pull(100))
        reader.close()
        intake.close()


if __name__ == '__main__':
    main()
