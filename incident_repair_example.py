"""Minimal runnable example for the offline incident repair.

The original three-media archive from ``seal_incident`` loses medium ``C``
permanently and the source SQLite database is removed.  ``repair_incident``
re-verifies every surviving old replica against the original catalog, appends
fresh replacement objects onto survivors A/B and a spare D under explicit
append quotas, and returns a separately receipted layout.  A new
``IncidentArchive`` opened in another process with ``repair=(layout, receipt)``
checks BOTH trusted receipts at construction and then tolerates any one of the
three valid media going offline or returning bad bytes.

Run:

    python3 -B incident_repair_example.py
"""
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, MultiPeerIntake, Sample
from incident_archive import (
    DirectoryMedia,
    IncidentArchive,
    repair_incident,
    seal_incident,
)


class ToggleMedia:
    """Wrap a DirectoryMedia so a query process can flip faults on/off."""

    def __init__(self, inner):
        self.inner = inner
        self.offline = False
        self.bad = False

    def put(self, key, data):
        return self.inner.put(key, data)

    def get(self, key):
        if self.offline:
            raise OSError('medium offline')
        data = self.inner.get(key)
        if self.bad:
            return bytes((b ^ 0x5A) & 0xFF for b in data)
        return data


def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        db_path = root / 'incident.db'

        intake = MultiPeerIntake(
            db_path, {'P': ('127.0.0.1', 35001)}, bind_host='127.0.0.1',
            lifetime=10 ** 9, max_age=20, probe_timeout=1000)
        calibration = Calibration(10 ** 9)
        calibration.observe(Sample(0, 0, 0, 0))
        intake._calibrations['P'] = calibration
        # Three full 8192-byte rows at distinct ticks.
        for index, event_id in enumerate(('a', 'b', 'c')):
            tick = 10 * (index + 1)
            intake.submit(
                'P', f'P/{event_id}', tick,
                bytes([index + 1]) * 8192, 10 ** 12, tick)
        intake.close()

        original = ('A', 'B', 'C')
        disks = {name: DirectoryMedia(root / f'orig-{name}')
                 for name in original}
        catalog, catalog_receipt = seal_incident(
            db_path, ['P'], 0, 10 ** 12, disks)

        # The SQLite library and medium C are both gone for good.  The duty
        # side keeps catalog and catalog receipt as independent trusted files.
        db_path.unlink()
        for suffix in ('-wal', '-shm'):
            sidecar = Path(str(db_path) + suffix)
            if sidecar.exists():
                sidecar.unlink()
        retired_dir = disks['C'].directory
        shutil.rmtree(retired_dir)

        repair_media = {
            'A': DirectoryMedia(root / 'orig-A'),
            'B': DirectoryMedia(root / 'orig-B'),
            'D': DirectoryMedia(root / 'spare-D'),  # empty spare
        }

        # Quotas: at most this many appends per medium during this repair.
        slots = {'A': 2, 'B': 2, 'D': 4}
        status, layout, layout_receipt = repair_incident(
            catalog, catalog_receipt, repair_media,
            retired='C', spare='D', slots=slots)
        print('repair status       :', status)
        print('layout bytes        :', len(layout))
        print('layout receipt      :', layout_receipt)

        if status == 'unrecoverable':
            print('a logical block has no verifiable survivor copy; '
                  'no object was written')
            return
        if status == 'no_capacity':
            print('quotas cannot hold a valid plan; no object was written. '
                  'Raise the quotas and retry.')
            return

        # Save the new layout and its own receipt independently, like the
        # catalog pair.  The next shift opens the reader in a fresh process
        # using only the two receipts and the three valid media directories.
        (root / 'layout.bin').write_bytes(layout)
        (root / 'layout-receipt.txt').write_text(layout_receipt)

        query_media = {
            'A': ToggleMedia(DirectoryMedia(root / 'orig-A')),
            'B': ToggleMedia(DirectoryMedia(root / 'orig-B')),
            'D': ToggleMedia(DirectoryMedia(root / 'spare-D')),
        }
        # Construction verifies the catalog receipt AND the layout receipt and
        # binds the layout to this exact archive; it never reads media.
        archive = IncidentArchive(
            catalog, catalog_receipt, query_media,
            repair=(layout, layout_receipt))

        for fault in (None, 'A', 'B', 'D'):
            for medium in query_media.values():
                medium.offline = False
                medium.bad = False
            if fault is not None:
                query_media[fault].offline = True
            status, rows = archive.query('P', 10, 10)  # narrow: row P/a
            print(f'fault={fault}: query ->', status,
                  'verified_bytes=', len(rows[0][2]) if rows else 0)

        # Corrupt-object fault on the spare: hash verification falls back.
        for medium in query_media.values():
            medium.offline = False
        query_media['D'].bad = True
        status, rows = archive.query('P', 10, 10)
        print('D returns bad bytes :', status,
              'verified_bytes=', len(rows[0][2]) if rows else 0)

        # All media down: an honest unavailable, never partial rows; the same
        # reader succeeds again after recovery.
        for medium in query_media.values():
            medium.offline = True
            medium.bad = False
        print('all media down      :', archive.query('P', 10, 10)[0])
        for medium in query_media.values():
            medium.offline = False
        print('after recovery      :', archive.query('P', 10, 10)[0])


if __name__ == '__main__':
    main()
