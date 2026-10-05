"""OS-held locks survive service restarts without relying on reusable process IDs."""
import json
import os
from pathlib import Path
import time
import uuid


class ProcessLock:
    def __init__(self, path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = path.open('a+b')
        self.handle.seek(0, 2)
        if self.handle.tell() == 0:
            self.handle.write(b'0')
            self.handle.flush()
        self.held = False

    def acquire(self, timeout=0.0, interval=0.05):
        """Take the lock, retrying for up to ``timeout`` seconds.

        ``locked()`` probes briefly take the lock themselves, so a process
        starting at that instant must retry instead of mistaking the probe
        for a running owner.
        """
        deadline = time.monotonic() + timeout
        while not self._try_acquire():
            if time.monotonic() >= deadline:
                return False
            time.sleep(interval)
        return True

    def _try_acquire(self):
        self.handle.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.held = True
            return True
        except OSError:
            return False

    def close(self):
        if self.held:
            self.handle.seek(0)
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.handle, fcntl.LOCK_UN)
        self.handle.close()


def locked(path):
    lock = ProcessLock(path)
    try:
        return not lock.acquire()
    finally:
        lock.close()


def write_state(path, data):
    path = Path(path)
    temporary = path.with_suffix('.' + uuid.uuid4().hex + '.tmp')
    try:
        with temporary.open('x', encoding='utf8') as handle:
            json.dump(data, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
