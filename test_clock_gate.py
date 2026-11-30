import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from clock_gate import Calibration, Collector, Sample
from demo import exercise


class ClockGateTests(unittest.TestCase):
    def test_real_exchange_changes_stored_results(self):
        with TemporaryDirectory() as tmp:
            self.assertEqual(exercise(Path(tmp) / 'events.db'),
                             ((27, 33), ('accepted', 'uncertain', 'expired'), (29, 31), 'accepted',
                              ((b'first', 110, 116), (b'delayed', 120, 122))))

    def test_expiration_and_discontinuity_remove_authority(self):
        with TemporaryDirectory() as tmp:
            cal = Calibration(5)
            out = Collector(Path(tmp) / 'events.db', cal, 5)
            cal.observe(Sample(1, 11, 11, 2))
            self.assertEqual(out.ingest(12, b'good', 5), 'accepted')
            self.assertEqual(out.ingest(12, b'expired sample', 7), 'uncalibrated')
            cal.observe(Sample(7, 17, 17, 8))
            with self.assertRaisesRegex(ValueError, 'discontinuity'):
                cal.observe(Sample(9, 99, 100, 10))
            self.assertEqual(out.ingest(100, b'jump', 10), 'uncalibrated')
            self.assertEqual(out.records(), ((b'good', 2, 3),))
