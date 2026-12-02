"""Minimal runnable example for replica_refresh.

It prepares a WAL-mode MultiPeerIntake source with deterministic
zero-width calibrations, delivers one refresh as the inspection team's
previous mirror version, then runs a second refresh with ``limit=1`` that
shows:

* the first page is transmitted before the freeze (starting at the
  Python-min ``(peer, event_id)`` key);
* a lost source ack after the target committed is recovered by closing and
  reopening both ends and re-delivering the identical page;
* when to call ``freeze()`` -- only after ``pull`` returns ``None`` (the
  prefetch scan is exhausted);
* corrections for rows that changed or sort before the scan cursor, while
  an unchanged prefetched row is not resent;
* when the new mirror becomes visible -- only when the ordered final page
  is received in one atomic activation; a second loss of the final receipt
  is replayed idempotently without rolling the version back.

Run:

    python3 -B replica_example.py
"""
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, MultiPeerIntake, Sample, purge_before
from replica_refresh import ReplicaSource, ReplicaTarget, read_replica


def enable_wal(path):
    con = sqlite3.connect(str(path))
    con.execute('PRAGMA journal_mode=WAL')
    con.close()


def intake_on(path):
    """A real MultiPeerIntake whose zero-width calibration maps t -> [t, t]."""
    intake = MultiPeerIntake(
        path, {'P': ('127.0.0.1', 33077)},
        bind_host='127.0.0.1', lifetime=10 ** 9, max_age=20,
        probe_timeout=1000)
    calibration = Calibration(10 ** 9)
    calibration.observe(Sample(0, 0, 0, 0))
    intake._calibrations['P'] = calibration
    return intake


def admit(intake, event_id, tick, payload):
    status = intake.submit('P', event_id, tick, payload, 10 ** 12, tick)
    assert status == 'accepted', (event_id, status)


def deliver_everything(source, target, limit):
    """Run a whole well-behaved refresh (freeze after the first None)."""
    frozen = False
    while True:
        page = source.pull(limit)
        if page is None:
            if not frozen:
                source.freeze()
                frozen = True
                continue
            return
        assert target.receive(page) == page[1]
        source.ack(page[1])
        if page[3] is not None:
            return


def show(tag, target_path):
    snapshot = read_replica(target_path)
    if snapshot is None:
        print(f'{tag}: read_replica -> None (no activated copy yet)')
    else:
        rid, fence, rows = snapshot
        print(f'{tag}: read_replica -> refresh={rid} fence={fence[:18]}... '
              f'rows={[(r[1], len(r[2]), r[3], r[4]) for r in rows]}')


def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        src_dir, tgt_dir = root / 'source', root / 'target'
        src_dir.mkdir()
        tgt_dir.mkdir()
        source_db = src_dir / 'intake.db'
        target_db = tgt_dir / 'mirror.db'

        # --- Seed the source with the rows of the previous mirror version.
        enable_wal(source_db)
        intake = intake_on(source_db)
        admit(intake, 'a', 100, b'old-a-payload')
        admit(intake, 'm', 100, b'old-m-payload')
        admit(intake, 'z', 200, b'z-stable-payload')
        intake.close()

        # --- Round 1: deliver the previous version that inspection reads.
        src = ReplicaSource(source_db, 'v1-previous')
        tgt = ReplicaTarget(target_db, 'v1-previous')
        deliver_everything(src, tgt, limit=16)
        src.close()
        tgt.close()
        show('previous version', target_db)

        # --- Round 2 begins; limit=1 means one row per page.
        rid = 'v2-resumable'
        src = ReplicaSource(source_db, rid)
        tgt = ReplicaTarget(target_db, rid)

        page1 = src.pull(1)
        print('\nfirst prefetch page:', page1[1],
              [(c[0], c[1], c[2], c[3], c[4]) for c in page1[2]])
        print('target receive ->', tgt.receive(page1))
        show('after page 1 (normal page)', target_db)  # still v1

        # --- Simulate the interruption: receive committed, source ack lost.
        src.close()
        tgt.close()
        src = ReplicaSource(source_db, rid)
        tgt = ReplicaTarget(target_db, rid)
        page1_again = src.pull(1)
        print('re-pull after reopen identical:', page1_again == page1)
        print('duplicate target receive ->', tgt.receive(page1_again),
              '(same page number, no re-apply)')
        src.ack(1)

        # --- Source keeps evolving between calls: purge old a/m, re-admit a
        # with new bytes/interval via a NEW MultiPeerIntake instance, and add
        # P/0 whose key sorts before the already scanned P/a.
        print('\npurge old P/a, P/m ->', purge_before(source_db, 101))
        intake = intake_on(source_db)
        admit(intake, 'a', 300, b'new-a-payload')   # new interval [300,300]
        admit(intake, '0', 900, b'zero-first-key')  # Python order P/0 < P/a
        intake.close()
        checkpoint = sqlite3.connect(source_db)
        print('independent wal_checkpoint(TRUNCATE) ->',
              checkpoint.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone())
        checkpoint.close()

        # --- Continue prefetch: the stable P/z is the next page.
        page2 = src.pull(1)
        print('next prefetch page:', page2[1],
              [(c[0], c[2]) for c in page2[2]])
        tgt.receive(page2)
        src.ack(2)

        exhausted = src.pull(1)
        print('prefetch pull now returns:', exhausted,
              '-> freeze() is allowed now')
        fence = src.freeze()
        print('frozen delivery point fence:', fence)

        # Post-freeze source churn cannot change the pinned delivery.
        print('post-freeze purge new P/a and P/z ->',
              purge_before(source_db, 900))
        intake = intake_on(source_db)
        admit(intake, 'post', 900, b'written-after-freeze')
        intake.close()
        src.close()
        src = ReplicaSource(source_db, rid)
        print('fence after source changes + source rebuild:',
              src.freeze() == fence)

        # --- Correction pages (P/0 and the changed P/a); P/z is not resent.
        final_page = None
        while True:
            page = src.pull(1)
            if page is None:
                break
            if page[3] is not None:
                final_page = page  # final page is pulled but not received yet
                break
            number = tgt.receive(page)
            print(f'received correction page {number}:',
                  [(c[0], c[1], c[2]) for c in page[2]])
            src.ack(page[1])

        show('just before final activation', target_db)  # still v1
        print('final page pulled:', final_page[1],
              'empty changes, fence =', final_page[3])
        print('final page receive ->', tgt.receive(final_page),
              '; the complete new copy switches visible in this one commit')
        show('after final page', target_db)

        # --- The final acknowledgement is lost: close/reopen both ends and
        # replay the unacked final page.  The target recognises its last
        # received page and returns the same number without re-applying; the
        # activated version neither rolls back nor switches twice.
        src.close()
        tgt.close()
        src = ReplicaSource(source_db, rid)
        tgt = ReplicaTarget(target_db, rid)
        refinal = src.pull(1)
        print('final page re-pull after reopen identical:',
              refinal == final_page)
        print('final duplicate receive ->', tgt.receive(refinal))
        src.ack(refinal[1])
        print('source pull after final ack ->', src.pull(1))
        show('after receipt-loss recovery', target_db)
        src.close()
        tgt.close()

        print('\nExample complete: the mirror is an independent SQLite copy; '
              'inspection reads never see mixed rows.')


if __name__ == '__main__':
    main()
