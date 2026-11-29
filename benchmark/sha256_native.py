"""ctypes wrapper around ARM SHA-256 crypto (.so built on the Pi)."""

from __future__ import annotations

import ctypes
from pathlib import Path

_LIB = None
_HASH_N = None


def _load():
    global _LIB, _HASH_N
    if _LIB is not None:
        return _HASH_N is not None
    here = Path(__file__).resolve().parent
    for name in ("libsha256_hw.so", "native/libsha256_hw.so"):
        path = here / name
        if path.is_file():
            lib = ctypes.CDLL(str(path))
            lib.hash_n.argtypes = [
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_int,
                ctypes.c_char_p,
            ]
            lib.hash_n.restype = None
            _LIB = lib
            _HASH_N = lib.hash_n
            return True
    _LIB = False
    return False


def available() -> bool:
    try:
        return _load()
    except OSError:
        return False


def hash_n(data: bytes, iterations: int) -> bytes:
    if not _load():
        raise RuntimeError("libsha256_hw.so not loaded")
    out = ctypes.create_string_buffer(32)
    _HASH_N(data, len(data), int(iterations), out)
    return out.raw
