"""Minimal runnable example for incident_archive.

A two-peer WAL database is prepared through the real MultiPeerIntake entry
with deterministic (zero-width) calibrations.  The incident is sealed onto
three file-backed media; the catalog and its SHA-256 receipt are saved as
independent duty-side files.  The source SQLite database is then removed and
the evidence is queried from a rebuilt reader.  The example also shows the
``unavailable`` status when every medium is offline and how the same reader
succeeds again after the media recover.

Run:

    python3 -B incident_archive_example.py
"""
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, MultiPeerIntake, Sample
from incident_archive import DirectoryMedia, IncidentArchive, seal_incident


class ToggleMedia:
    """File media wrapper that can flip offline between queries."""

    def __init__(self, inner):
        self.inner = inner
        self.offline = False

    def put(self, key, data):
        return self.inner.put(key, data)

    def get(self, key):
        if self.offline:
            raise OSError('medium offline')
        return self.inner.get(key)


def calibrated_intake(path):
    intake = MultiPeerIntake(
        path,
        {'P': ('127.0.0.1', 33001), 'R': ('127.0.0.1', 33002)},
        bind_host='127.0.0.1', lifetime=10 ** 9, max_age=20,
        probe_timeout=1000)
    # Sample(0, 0, 0, 0) maps remote tick t to the exact local interval [t, t].
    for peer in ('P', 'R'):
        calibration = Calibration(10 ** 9)
        calibration.observe(Sample(0, 0, 0, 0))
        intake._calibrations[peer] = calibration
    return intake


def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        db_path = root / 'incident.db'

        # WAL lets a seal snapshot coexist with a concurrent committing
        # connection; the archive itself only needs a consistent read view.
        wal = sqlite3.connect(db_path)
        wal.execute('PRAGMA journal_mode=WAL')
        wal.close()

        intake = calibrated_intake(db_path)
        crossing = b'cross-block-boundary-' * 400  # 8400 bytes: crosses 8192
        # Submissions advance the intake's single caller clock, so order the
        # ticks non-decreasingly; equal ticks may repeat.
        intake.submit('P', 'edge', 95, b'edge at 95', 10 ** 12, 95)
        intake.submit('P', 'cross', 100, crossing, 10 ** 12, 100)
        intake.submit('P', 'zero', 100, b'', 10 ** 12, 100)
        intake.submit('R', 'end', 108, b'archive-end-short', 10 ** 12, 108)
        intake.close()

        media_dirs = [root / f'media-{i}' for i in range(3)]
        media_names = ('M1', 'M2', 'M3')
        media = {name: DirectoryMedia(directory)
                 for name, directory in zip(media_names, media_dirs)}

        catalog, receipt = seal_incident(db_path, ['P', 'R'], 95, 110, media)

        # The duty side saves the catalog and the trusted receipt SEPARATELY.
        catalog_path = root / 'catalog.bin'
        receipt_path = root / 'receipt.txt'
        catalog_path.write_bytes(catalog)
        receipt_path.write_text(receipt)
        print('saved catalog:', catalog_path.stat().st_size, 'bytes')
        print('saved receipt :', receipt)

        # The original SQLite library is gone; forensics use only the saved
        # catalog/receipt and the three media directories (rebuildable in
        # another process).
        db_path.unlink()
        for suffix in ('-wal', '-shm'):
            sidecar = Path(str(db_path) + suffix)
            if sidecar.exists():
                sidecar.unlink()

        saved_catalog = catalog_path.read_bytes()
        saved_receipt = receipt_path.read_text()
        rebuilt_media = {
            name: ToggleMedia(DirectoryMedia(directory))
            for name, directory in zip(media_names, media_dirs)
        }
        archive = IncidentArchive(saved_catalog, saved_receipt, rebuilt_media)

        status, rows = archive.query('P', 100, 100)
        print('P[100,100] ->', status)
        for peer, event_id, payload, earliest, latest in rows:
            print('  row:', peer, event_id, 'payload_bytes=', len(payload),
                  'interval=[%s,%s]' % (earliest, latest),
                  'verified=', payload == crossing or payload == b'')

        # R has no row inside [95,99]: the trusted catalog proves emptiness,
        # so this returns ok/() without reading any medium.
        for medium in rebuilt_media.values():
            medium.offline = True
        print('R[95,99] with all media down ->', archive.query('R', 95, 99))
        print('P[100,100] with all media down ->',
              archive.query('P', 100, 100)[0], '(no partial rows returned)')

        # Media recover; the same reader object retries and succeeds.
        for medium in rebuilt_media.values():
            medium.offline = False
        status, rows = archive.query('P', 100, 100)
        print('P[100,100] after recovery ->', status,
              [(r[1], len(r[2])) for r in rows])

        # A catalog byte flip fails receipt verification at construction and
        # never touches a medium.
        tampered = saved_catalog[:-1] + bytes([saved_catalog[-1] ^ 0x01])
        try:
            IncidentArchive(tampered, saved_receipt, rebuilt_media)
        except ValueError as exc:
            print('tampered catalog rejected ->', exc)


if __name__ == '__main__':
    main()
