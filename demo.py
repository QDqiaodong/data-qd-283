import socket
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from clock_gate import Calibration, Collector, probe, reply


def measure(local, remote):
    local_clock, remote_clock = iter(local), iter(remote)
    client, server = socket.socketpair(type=socket.SOCK_DGRAM)
    with client, server:
        client.settimeout(2)
        server.settimeout(2)
        worker = Thread(target=reply, args=(server, remote_clock.__next__))
        worker.start()
        try:
            return probe(client, local_clock.__next__)
        finally:
            worker.join()


def exercise(path):
    cal = Calibration(lifetime=30)
    collector = Collector(path, cal, 15)
    broad = cal.observe(measure((100, 108), (133, 135)))
    accepted = collector.ingest(143, b'first', 120)
    uncertain = collector.ingest(151, b'delayed', 120)
    expired = collector.ingest(90, b'stale', 120)
    narrow = cal.observe(measure((121, 123), (152, 152)))
    retried = collector.ingest(151, b'delayed', 123)
    return broad, (accepted, uncertain, expired), narrow, retried, collector.records()


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        result = exercise(Path(tmp) / 'samples.db')
        assert result == ((27, 33), ('accepted', 'uncertain', 'expired'), (29, 31), 'accepted',
                          ((b'first', 110, 116), (b'delayed', 120, 122))), result
        print('offset=%s decisions=%s narrowed=%s retry=%s stored=%s' % result)
