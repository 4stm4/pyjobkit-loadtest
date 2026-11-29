"""ctypes + SharedMemory wrapper around the packed job ring."""

from __future__ import annotations

import ctypes
from multiprocessing import shared_memory
from pathlib import Path

_LIB = None


def _load():
    global _LIB
    if _LIB is not None:
        return _LIB is not False
    here = Path(__file__).resolve().parent
    for name in ("libjobring.so", "native/libjobring.so"):
        path = here / name
        if not path.is_file():
            continue
        lib = ctypes.CDLL(str(path))
        lib.job_ring_footprint.argtypes = [ctypes.c_uint32, ctypes.c_uint32]
        lib.job_ring_footprint.restype = ctypes.c_size_t
        lib.job_ring_init.argtypes = [
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_uint32,
            ctypes.c_uint32,
        ]
        lib.job_ring_init.restype = ctypes.c_int
        lib.job_ring_intern.argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_uint32,
        ]
        lib.job_ring_intern.restype = ctypes.c_int32
        lib.job_ring_produce_n.argtypes = [
            ctypes.c_void_p,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_uint32,
        ]
        lib.job_ring_produce_n.restype = ctypes.c_uint32
        lib.job_ring_claim.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
        lib.job_ring_claim.restype = ctypes.c_uint32
        lib.job_ring_qsize.argtypes = [ctypes.c_void_p]
        lib.job_ring_qsize.restype = ctypes.c_uint64
        lib.job_ring_cap.argtypes = [ctypes.c_void_p]
        lib.job_ring_cap.restype = ctypes.c_uint32
        _LIB = lib
        return True
    _LIB = False
    return False


def available() -> bool:
    try:
        return _load()
    except OSError:
        return False


class SharedJobRing:
    """Packed (id, kind, payload_off) ring in a shared-memory block."""

    KIND_HASH = 1

    def __init__(
        self,
        *,
        cap: int = 1 << 18,
        arena: int = 1 << 20,
        name: str | None = None,
        size: int | None = None,
        create: bool = True,
        payload: bytes = b"benchmark",
    ) -> None:
        if not _load():
            raise RuntimeError("libjobring.so not loaded")
        lib = _LIB
        if create:
            footprint = int(lib.job_ring_footprint(cap, arena))
            if footprint <= 0:
                raise ValueError("cap must be a power of two")
            self.shm = shared_memory.SharedMemory(create=True, size=footprint)
            self._owns = True
        else:
            if not name or not size:
                raise ValueError("attach requires name and size")
            self.shm = shared_memory.SharedMemory(name=name)
            self._owns = False
        self._cbuf = ctypes.c_char.from_buffer(self.shm.buf)
        self._ptr = ctypes.addressof(self._cbuf)
        if create:
            rc = lib.job_ring_init(self._ptr, footprint, cap, arena)
            if rc != 0:
                self.shm.close()
                self.shm.unlink()
                raise RuntimeError("job_ring_init failed")
        self.cap = int(lib.job_ring_cap(self._ptr))
        self._payload_off = 0
        self._payload_len = len(payload)
        if create:
            off = lib.job_ring_intern(self._ptr, payload, len(payload))
            if off < 0:
                self.shm.close()
                self.shm.unlink()
                raise RuntimeError("job_ring_intern failed")
            self._payload_off = int(off)
        self.name = self.shm.name
        self.size = self.shm.size

    @classmethod
    def attach(cls, name: str, size: int) -> "SharedJobRing":
        ring = object.__new__(cls)
        if not _load():
            raise RuntimeError("libjobring.so not loaded")
        ring.shm = shared_memory.SharedMemory(name=name)
        ring._owns = False
        ring._cbuf = ctypes.c_char.from_buffer(ring.shm.buf)
        ring._ptr = ctypes.addressof(ring._cbuf)
        ring.cap = int(_LIB.job_ring_cap(ring._ptr))
        ring._payload_off = 0
        ring._payload_len = 9
        ring.name = name
        ring.size = size
        return ring

    def produce_n(self, n: int, *, kind: int = KIND_HASH) -> int:
        if n <= 0:
            return 0
        return int(
            _LIB.job_ring_produce_n(
                self._ptr, kind, self._payload_off, self._payload_len, int(n)
            )
        )

    def claim(self, limit: int) -> int:
        if limit <= 0:
            return 0
        return int(_LIB.job_ring_claim(self._ptr, int(limit)))

    def qsize(self) -> int:
        return int(_LIB.job_ring_qsize(self._ptr))

    def close(self) -> None:
        try:
            self.shm.close()
        except Exception:
            pass

    def unlink(self) -> None:
        if not self._owns:
            return
        try:
            self.shm.unlink()
        except Exception:
            pass
