"""Rolling replacement entry point for a running :class:`MultiPeerIntake`.

``RollingIntake`` keeps the exact ``MultiPeerIntake`` behaviour (same rules,
same SQLite schema and file, same real IPv4 UDP probes) inside a dedicated
worker process.  The control process (the one holding the ``RollingIntake``
object) only serializes the four public calls and orchestrates replacement:

* construction starts the *active* worker, which owns the intake, its SQLite
  connection and every live probe socket;
* :meth:`prepare_replacement` starts one independent candidate process and
  waits until its own intake is ready to receive a handover;
* :meth:`promote` runs the optional authorization hook in the control
  process, takes a **boundary snapshot** of the active intake (last tick,
  per-peer calibrations, every identity and status, every in-flight probe's
  start tick and socket, cumulative identity/probe counters) and relays it
  to the candidate together with the live socket descriptors.  The sockets
  are passed with ``SCM_RIGHTS`` through the multiprocessing pipe, so the
  candidate references the *same bound UDP endpoints* and the same receive
  queues; replies already queued at the old endpoint survive the switch;
* on success the candidate becomes active (``active_pid`` changes) and the
  previous worker exits and is reaped before :meth:`promote` returns; on any
  failure the old active worker and its endpoints keep serving and the
  failed candidate is reaped, so a new candidate can be prepared.

The wire protocol is internal; callers only use the public methods below.
The control side calls ``submit``/``status``/``advance``/``records``
serially and may pause between any two calls; peers may send datagrams at
any time.
"""
from __future__ import annotations

import multiprocessing as mp
import os
import sys
import time
import traceback

# The module lives next to clock_gate.py; make the import robust regardless
# of the caller's working directory / sys.path.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from clock_gate import (  # noqa: E402
    Calibration,
    MultiPeerIntake,
    _Event,
    _Request,
)

# Generous handshakes: startup is a fork plus a SQLite open and is normally
# milliseconds, but these bounds only protect against a wedged worker.
_HANDSHAKE_TIMEOUT = 30.0
_CALL_TIMEOUT = 60.0
_SHUTDOWN_TIMEOUT = 15.0
_REAP_POLL = 0.05


# ---------------------------------------------------------------------------
# Worker-side helpers (module level so multiprocessing can target them).
# ---------------------------------------------------------------------------

def _build_config(path, peers, *, bind_host, lifetime, max_age, probe_timeout):
    """Validate with the real constructor and return a picklable config.

    A throwaway control-side instance gives identical argument/address
    validation and normalization; it owns no network resource and its
    database connection is closed immediately.  The long-lived intake is
    constructed inside the worker process.
    """
    validator = MultiPeerIntake(
        path, peers, bind_host=bind_host, lifetime=lifetime,
        max_age=max_age, probe_timeout=probe_timeout)
    config = {
        'path': os.fspath(validator.path),
        'peers': dict(validator._peers),
        'bind_host': validator.bind_host,
        'lifetime': validator.lifetime,
        'max_age': validator.max_age,
        'probe_timeout': validator.probe_timeout,
    }
    validator.close()
    return config


def _take_snapshot(intake):
    """Return ``(state, live_sockets)`` describing the intake at this instant.

    ``live_sockets`` parallels ``state['requests']`` and contains the actual
    bound ``socket.socket`` objects; pickling them over the control pipe
    hands their descriptors to the receiver (SCM_RIGHTS), preserving the
    original return endpoints and their receive queues.
    """
    request_meta = []
    sockets = []
    for request in intake._requests:
        if request.sock is None:
            continue
        request_meta.append((request.peer, request.started, request.state))
        sockets.append(request.sock)

    state = {
        'last_now': intake._last_now,
        'probes_sent': intake._probes_sent,
        'cal_last': {name: calibration._last
                     for name, calibration in intake._calibrations.items()},
        'calibrations': {
            name: [tuple(sample) for sample in calibration._samples]
            for name, calibration in intake._calibrations.items()
        },
        'events': [
            (event.peer, event.event_id, event.remote_time,
             event.payload, event.deliver_by, event.status)
            for event in intake._events.values()
        ],
        'requests': request_meta,
    }
    return state, sockets


def _apply_restore(intake, state, sockets):
    """Replace the intake's in-memory handover state with ``state``.

    Any sockets adopted from an earlier transfer are closed first (their
    underlying endpoints stay alive as long as the source process or another
    recipient references them).  The SQLite connection and file are shared
    as-is; committed rows are already durable.
    """
    for sock in list(intake._open_sockets):
        intake._close_socket(sock)
    intake._open_sockets.clear()
    intake._requests.clear()
    intake._events.clear()
    intake._calibrations.clear()

    intake._last_now = state['last_now']
    intake._probes_sent = int(state['probes_sent'])

    for name, samples in state['calibrations'].items():
        calibration = Calibration(intake.lifetime)
        calibration._samples = [
            (int(at), int(low), int(high)) for at, low, high in samples
        ]
        calibration._last = state['cal_last'].get(name)
        intake._calibrations[name] = calibration

    for peer, event_id, remote_time, payload, deliver_by, status in state['events']:
        event = _Event(
            peer, event_id, int(remote_time), bytes(payload),
            int(deliver_by), status)
        intake._events[(peer, event_id)] = event

    for (peer, started, request_state), sock in zip(state['requests'], sockets):
        # The descriptor already carries O_NONBLOCK from the origin, but set
        # it explicitly so the reconstructed Python socket behaves exactly
        # like the one MultiPeerIntake opened.
        sock.setblocking(False)
        request = _Request(peer=peer, sock=sock,
                           started=int(started), state=request_state)
        intake._requests.append(request)
        intake._open_sockets.add(sock)


def _serve_loop(intake, conn):
    """Process serialized control messages until ``shutdown`` or EOF."""
    while True:
        try:
            message = conn.recv()
        except EOFError:
            return
        except OSError:
            return

        tag = message[0]
        if tag == 'shutdown':
            try:
                intake.close()
            except Exception:  # pragma: no cover - defensive shutdown path
                traceback.print_exc()
            try:
                conn.send(('bye',))
            except OSError:
                pass
            return

        if tag == 'call':
            _, seq, method, args, kwargs = message
            try:
                result = getattr(intake, method)(*args, **kwargs)
                conn.send(('reply', seq, True, result))
            except Exception as exc:  # same domain errors as direct use
                try:
                    conn.send(('reply', seq, False, exc))
                except Exception:  # pragma: no cover - pipe gone
                    return
            continue

        if tag == 'snapshot':
            _, seq = message
            try:
                state, sockets = _take_snapshot(intake)
                conn.send(('snapshot_reply', seq, state, sockets))
            except Exception:
                try:
                    conn.send(('snapshot_error', seq, traceback.format_exc()))
                except OSError:
                    return
            continue

        if tag == 'restore':
            _, seq, state, sockets = message
            try:
                _apply_restore(intake, state, sockets)
                conn.send(('restore_ack', seq, True, ''))
            except Exception:
                try:
                    conn.send(('restore_ack', seq, False,
                               traceback.format_exc()))
                except OSError:
                    return
            continue


def _worker_main(conn, config, ready_tag):
    """Entry point for both the active worker and a replacement candidate."""
    intake = None
    try:
        intake = MultiPeerIntake(**config)
        conn.send((ready_tag, os.getpid()))
    except BaseException:  # report any bootstrap failure to the control side
        try:
            conn.send(('error', traceback.format_exc()))
        except OSError:
            pass
        if intake is not None:
            try:
                intake.close()
            except Exception:
                pass
        return
    _serve_loop(intake, conn)


# ---------------------------------------------------------------------------
# Control side.
# ---------------------------------------------------------------------------

def _recv_message(conn, timeout):
    """Wait for one message; raise TimeoutError/EOFError/OSError on failure."""
    if not conn.poll(timeout):
        raise TimeoutError(f'timed out after {timeout:.0f}s waiting for worker')
    return conn.recv()


def _reap_process(proc, timeout=_SHUTDOWN_TIMEOUT):
    """Join/reap a managed process without ever raising.

    The authorization callback (or the surrounding test) may have killed and
    even waitpid'd the candidate itself; multiprocessing's own bookkeeping can
    then report the process as still alive.  Every reaping path here is
    defensive so ``promote``/``close`` always return to the caller.
    """
    if proc is None:
        return
    try:
        proc.join(timeout)
    except Exception:  # reaping must never mask the promote/close result
        pass

    if proc.is_alive():
        try:
            proc.terminate()
        except OSError:
            pass
        try:
            proc.join(5.0)
        except Exception:
            pass

    if proc.is_alive():
        try:
            proc.kill()
        except OSError:
            pass
        try:
            proc.join(5.0)
        except Exception:
            pass

    pid = getattr(proc, 'pid', None)
    if pid is None:
        return
    # Last-resort non-blocking reap in case an external waiter consumed the
    # child status and multiprocessing did not.
    for _ in range(20):
        try:
            reaped_pid, _status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            break
        if reaped_pid == pid:
            break
        time.sleep(_REAP_POLL)


def _pid_is_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # pragma: no cover - same user, not expected
        return True
    except OSError:
        return False
    return True


class _CandidateHandle:
    __slots__ = ('pid', 'proc', 'conn')

    def __init__(self, pid, proc, conn):
        self.pid = pid
        self.proc = proc
        self.conn = conn


class RollingIntake:
    """A ``MultiPeerIntake`` served by a replaceable independent process.

    The four data-plane methods have exactly the ``MultiPeerIntake``
    semantics; ``active_pid`` names the process currently serving them.
    """

    def __init__(self, path, peers, *, bind_host, lifetime, max_age,
                 probe_timeout):
        # Raises ValueError for every invalid argument before any process is
        # started, matching direct MultiPeerIntake construction.
        self._config = _build_config(
            path, peers, bind_host=bind_host, lifetime=lifetime,
            max_age=max_age, probe_timeout=probe_timeout)

        # Fork gives deterministic Linux process semantics and makes the
        # module-level worker target trivially picklable; fd sharing itself
        # uses SCM_RIGHTS over the pipe.
        self._ctx = mp.get_context('fork')
        self._seq = 0
        self._closed = False
        self._candidate = None
        self._active_pid = None

        active_conn, child_conn = self._ctx.Pipe(duplex=True)
        self._active_conn = active_conn
        self._active_proc = self._ctx.Process(
            target=_worker_main,
            args=(child_conn, self._config, 'ready'),
            name='rolling-intake-active')
        self._active_proc.start()
        child_conn.close()

        try:
            message = _recv_message(self._active_conn, _HANDSHAKE_TIMEOUT)
        except (EOFError, TimeoutError, OSError) as exc:
            _reap_process(self._active_proc)
            self._close_conn(self._active_conn)
            self._active_conn = None
            raise OSError(f'active intake worker failed to start: {exc}') from exc

        if message[0] == 'error':
            _reap_process(self._active_proc)
            self._close_conn(self._active_conn)
            self._active_conn = None
            raise OSError('active intake worker failed to start:\n' + message[1])
        if message[0] != 'ready':
            _reap_process(self._active_proc)
            self._close_conn(self._active_conn)
            self._active_conn = None
            raise OSError(f'unexpected active worker handshake: {message[0]!r}')

        self._active_pid = self._active_proc.pid

    # ------------------------------------------------------------- public API

    @property
    def active_pid(self):
        """PID of the process currently serving the intake calls."""
        return self._active_pid

    def submit(self, peer, event_id, remote_time, payload, deliver_by, now):
        """Record an observation in the active worker; see MultiPeerIntake."""
        return self._call('submit',
                          (peer, event_id, remote_time, payload,
                           deliver_by, now), {})

    def status(self, peer, event_id):
        """Return the active worker's status for ``(peer, event_id)``."""
        return self._call('status', (peer, event_id), {})

    def advance(self, now):
        """Run one non-blocking intake tick in the active worker."""
        return self._call('advance', (now,), {})

    def records(self):
        """Return all committed rows from the shared SQLite database."""
        return self._call('records', (), {})

    def prepare_replacement(self):
        """Start one candidate and return its PID once it is ready.

        At most one candidate may exist; a second preparation while the
        current candidate is owned raises :class:`RuntimeError`.  A failed
        startup is reported as :class:`OSError`; the active worker keeps
        serving and preparation may be retried.
        """
        if self._closed:
            raise RuntimeError('RollingIntake is closed')
        if self._candidate is not None:
            raise RuntimeError('a replacement candidate is already prepared')

        cand_conn, child_conn = self._ctx.Pipe(duplex=True)
        proc = self._ctx.Process(
            target=_worker_main,
            args=(child_conn, self._config, 'hello'),
            name='rolling-intake-candidate')
        try:
            proc.start()
        except OSError as exc:
            child_conn.close()
            cand_conn.close()
            raise OSError(f'failed to start replacement candidate: {exc}') from exc
        child_conn.close()

        try:
            message = _recv_message(cand_conn, _HANDSHAKE_TIMEOUT)
        except (EOFError, TimeoutError, OSError) as exc:
            _reap_process(proc)
            self._close_conn(cand_conn)
            raise OSError(
                f'replacement candidate failed to become ready: {exc}') from exc

        if message[0] == 'error':
            _reap_process(proc)
            self._close_conn(cand_conn)
            raise OSError('replacement candidate failed to start:\n' + message[1])
        if message[0] != 'hello':
            _reap_process(proc)
            self._close_conn(cand_conn)
            raise OSError(
                f'unexpected candidate handshake: {message[0]!r}')

        self._candidate = _CandidateHandle(proc.pid, proc, cand_conn)
        return proc.pid

    def promote(self, pid, *, permit=None):
        """Authorize and perform the switch to the current candidate.

        Returns ``True`` when the candidate has taken the boundary state and
        endpoints and the previous active worker has exited and been reaped;
        ``active_pid`` is then the candidate PID.  Returns ``False`` (without
        touching the active worker) when the permit rejects/raises, when the
        candidate is dead after the hook, or when handover communication
        fails; the failed candidate is reaped and a new one may be prepared.
        Only the PID returned by the latest :meth:`prepare_replacement` is
        accepted; every other PID raises :class:`ValueError`.
        """
        if self._closed:
            raise RuntimeError('RollingIntake is closed')
        candidate = self._candidate
        if (candidate is None or not isinstance(pid, int)
                or isinstance(pid, bool) or pid != candidate.pid):
            raise ValueError(
                f'{pid!r} is not the current replacement candidate PID')

        # The authorization hook runs exactly once, in the control process.
        # It must not call this object's methods; it may inspect or kill the
        # candidate (as a deployment system doing final authorization would).
        if permit is not None:
            try:
                authorized = permit(candidate.pid)
            except Exception:
                self._abort_candidate(candidate)
                return False
            if not authorized:
                self._abort_candidate(candidate)
                return False

        # A candidate killed inside the hook still makes the hook return True:
        # the death check (and the handover exchange below) must catch it.
        if not candidate.proc.is_alive() or not _pid_is_alive(candidate.pid):
            _reap_process(candidate.proc)
            self._close_conn(candidate.conn)
            self._candidate = None
            return False

        # Boundary state plus the live probe endpoints, straight from the
        # still-active worker.  Datagrams queued on those sockets (including
        # replies sent from inside the permit hook) travel with the shared
        # receive queues.
        try:
            state, sockets = self._snapshot_active()
            self._restore_candidate(candidate.conn, state, sockets)
        except Exception:
            self._abort_candidate(candidate)
            return False

        # The candidate confirmed the handover.  Switch routing first, then
        # retire and reap the previous worker before returning success.
        old_conn = self._active_conn
        old_proc = self._active_proc
        self._active_conn = candidate.conn
        self._active_proc = candidate.proc
        self._active_pid = candidate.pid
        self._candidate = None

        self._shutdown_worker(old_conn, old_proc)
        return True

    def close(self):
        """Release every managed process and pipe.

        Idempotent.  Committed SQLite rows remain in the database file and
        stay readable through an independent connection.
        """
        if self._closed:
            return
        self._closed = True

        candidate = self._candidate
        if candidate is not None:
            self._candidate = None
            self._shutdown_worker(candidate.conn, candidate.proc)
            self._close_conn(candidate.conn)

        conn = self._active_conn
        proc = self._active_proc
        self._active_conn = None
        self._active_proc = None
        if conn is not None:
            self._shutdown_worker(conn, proc)
            self._close_conn(conn)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # ------------------------------------------------------------- internals

    def _next_seq(self):
        self._seq += 1
        return self._seq

    def _call(self, method, args, kwargs):
        if self._closed or self._active_conn is None:
            raise RuntimeError('RollingIntake is closed')
        conn = self._active_conn
        seq = self._next_seq()
        conn.send(('call', seq, method, args, kwargs))
        message = _recv_message(conn, _CALL_TIMEOUT)
        while not (message[0] == 'reply' and message[1] == seq):
            message = _recv_message(conn, _CALL_TIMEOUT)
        _tag, _seq, ok, payload = message
        if ok:
            return payload
        # The worker re-raised the original exception type/message.
        raise payload

    def _snapshot_active(self):
        seq = self._next_seq()
        self._active_conn.send(('snapshot', seq))
        message = _recv_message(self._active_conn, _CALL_TIMEOUT)
        while message[0] not in ('snapshot_reply', 'snapshot_error') or \
                message[1] != seq:
            message = _recv_message(self._active_conn, _CALL_TIMEOUT)
        if message[0] == 'snapshot_error':
            raise OSError('active worker snapshot failed:\n' + message[2])
        return message[2], message[3]

    def _restore_candidate(self, conn, state, sockets):
        seq = self._next_seq()
        try:
            conn.send(('restore', seq, state, sockets))
            message = _recv_message(conn, _HANDSHAKE_TIMEOUT)
            while not (message[0] == 'restore_ack' and message[1] == seq):
                message = _recv_message(conn, _HANDSHAKE_TIMEOUT)
            _tag, _seq, ok, text = message
            if not ok:
                raise OSError('candidate rejected handover state:\n' + text)
        finally:
            # The candidate has unpickled and applied the fds (the ack is
            # sent afterwards); these control-side references can go.
            for sock in sockets:
                self._close_socket(sock)

    @staticmethod
    def _close_socket(sock):
        try:
            sock.close()
        except OSError:
            pass

    def _abort_candidate(self, candidate):
        """Reject a candidate after a failed authorization/handover."""
        if self._candidate is candidate:
            self._candidate = None
        self._shutdown_worker(candidate.conn, candidate.proc)
        self._close_conn(candidate.conn)

    @staticmethod
    def _close_conn(conn):
        if conn is None:
            return
        try:
            conn.close()
        except OSError:
            pass

    def _shutdown_worker(self, conn, proc):
        """Ask a worker to close its intake and exit, then reap it."""
        if conn is not None:
            try:
                conn.send(('shutdown',))
            except (OSError, BrokenPipeError):
                pass
        _reap_process(proc)
        if proc is not None and proc.is_alive():
            try:
                proc.terminate()
            except OSError:
                pass
            _reap_process(proc, timeout=5.0)
        if proc is not None and proc.is_alive():
            try:
                proc.kill()
            except OSError:
                pass
            _reap_process(proc, timeout=5.0)
