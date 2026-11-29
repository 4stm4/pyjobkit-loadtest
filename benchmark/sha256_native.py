"""ctypes wrapper around ARM SHA-256 crypto (.so built on the Pi)."""

from __future__ import annotations

import ctypes
from pathlib import Path

_LIB = None
_HASH_N = None
_HASH_N_REPEAT = None


def _load():
    global _LIB, _HASH_N, _HASH_N_REPEAT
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
            _HASH_N = lib.hash_n
            if hasattr(lib, "hash_n_repeat"):
                lib.hash_n_repeat.argtypes = [
                    ctypes.c_char_p,
                    ctypes.c_size_t,
                    ctypes.c_int,
                    ctypes.c_int,
                    ctypes.c_char_p,
                ]
                lib.hash_n_repeat.restype = None
                _HASH_N_REPEAT = lib.hash_n_repeat
            _LIB = lib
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


def hash_n_repeat(data: bytes, jobs: int, iterations: int) -> bytes:
    """Hash ``jobs`` independent chains. Returns the last digest (must match ``hash_n``)."""
    if not _load():
        raise RuntimeError("libsha256_hw.so not loaded")
    out = ctypes.create_string_buffer(32)
    if _HASH_N_REPEAT is not None:
        _HASH_N_REPEAT(data, len(data), int(jobs), int(iterations), out)
        return out.raw
    digest = b""
    for _ in range(int(jobs)):
        digest = hash_n(data, iterations)
    return digest
