"""Calibrate independent tick domains and admit only provably fresh events."""
import sqlite3
import struct
from contextlib import closing
from dataclasses import dataclass


REPLY = struct.Struct('!QQ')
REQUEST = b'tick-v1'


@dataclass(frozen=True)
class Sample:
    started: int
    remote_received: int
    remote_sent: int
    finished: int

    def offset(self):
        low = self.remote_sent - self.finished
        high = self.remote_received - self.started
        if not (self.started <= self.finished and self.remote_received <= self.remote_sent and low <= high):
            raise ValueError('inconsistent exchange timestamps')
        return low, high


def reply(peer, clock):
    if peer.recv(64) != REQUEST:
        raise ValueError('unsupported clock request')
    received = clock()
    peer.send(REPLY.pack(received, clock()))


def probe(peer, clock):
    started = clock()
    peer.send(REQUEST)
    frame = peer.recv(REPLY.size + 1)
    finished = clock()
    if len(frame) != REPLY.size:
        raise ValueError('invalid clock response')
    remote_received, remote_sent = REPLY.unpack(frame)
    return Sample(started, remote_received, remote_sent, finished)


class Calibration:
    def __init__(self, lifetime, capacity=8):
        if lifetime <= 0 or capacity <= 0:
            raise ValueError('positive lifetime and capacity required')
        self.lifetime = lifetime
        self.capacity = capacity
        self._samples = []
        self._last = None

    def _prune(self, now):
        if self._last is not None and now < self._last:
            raise ValueError('local clock moved backwards')
        self._last = now
        self._samples = [(at, low, high) for at, low, high in self._samples if now - at < self.lifetime]

    def _bounds(self):
        return max(low for _, low, _ in self._samples), min(high for _, _, high in self._samples)

    def observe(self, sample):
        low, high = sample.offset()
        self._prune(sample.finished)
        if self._samples:
            current_low, current_high = self._bounds()
            if low > current_high or high < current_low:
                self._samples.clear()
                raise ValueError('clock discontinuity invalidated calibration')
        self._samples.append((sample.finished, low, high))
        self._samples = self._samples[-self.capacity:]
        return self._bounds()

    def local_window(self, remote_time, now):
        self._prune(now)
        if not self._samples:
            return None
        low, high = self._bounds()
        return remote_time - high, remote_time - low


class Collector:
    def __init__(self, path, calibration, max_age):
        if not 0 < max_age <= calibration.lifetime:
            raise ValueError('max_age must fit the calibration lifetime')
        self.path = path
        self.calibration = calibration
        self.max_age = max_age
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS accepted (payload BLOB NOT NULL, '
                       'earliest INTEGER NOT NULL, latest INTEGER NOT NULL)')

    def ingest(self, remote_time, payload, now):
        window = self.calibration.local_window(remote_time, now)
        if window is None:
            return 'uncalibrated'
        earliest, latest = window
        if latest < now - self.max_age:
            return 'expired'
        if earliest > now:
            return 'future'
        if earliest < now - self.max_age or latest > now:
            return 'uncertain'
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute('INSERT INTO accepted VALUES (?,?,?)', (bytes(payload), earliest, latest))
        return 'accepted'

    def records(self):
        with closing(sqlite3.connect(self.path)) as db:
            return tuple(db.execute('SELECT payload, earliest, latest FROM accepted ORDER BY rowid'))
