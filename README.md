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
