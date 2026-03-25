import json
import os
import threading
import time
from typing import Iterable, Optional, Set


class SymbolDenylist:
    """
    File-backed denylist with hot reload (mtime-based, rate-limited).

    The file format is a JSON array, e.g. ["42USDT", "FOOUSDT"].
    """

    def __init__(self, path: str, reload_interval_seconds: int = 5):
        self._path = path
        self._reload_interval_seconds = max(1, int(reload_interval_seconds))

        self._lock = threading.Lock()
        self._symbols: Set[str] = set()

        self._last_check_ts = 0.0
        self._last_mtime: Optional[float] = None
        self._last_error_mtime: Optional[float] = None

    def is_denied(self, symbol: str) -> bool:
        if not symbol:
            return False
        self._reload_if_needed()
        sym = symbol.upper()
        with self._lock:
            return sym in self._symbols

    def get_symbols(self) -> Set[str]:
        self._reload_if_needed()
        with self._lock:
            return set(self._symbols)

    def replace_symbols(self, symbols: Iterable[str]) -> None:
        normalized = {str(s).upper() for s in symbols if str(s).strip()}
        with self._lock:
            self._symbols = normalized

    def _reload_if_needed(self) -> None:
        now = time.time()
        with self._lock:
            if now - self._last_check_ts < self._reload_interval_seconds:
                return
            self._last_check_ts = now

            try:
                st = os.stat(self._path)
            except FileNotFoundError:
                # Missing file means "no denylist" (empty).
                self._symbols = set()
                self._last_mtime = None
                self._last_error_mtime = None
                return
            except Exception as e:
                # Keep the existing in-memory set on unexpected errors.
                print(f"⚠️ [Denylist] stat failed for {self._path}: {e}")
                return

            mtime = st.st_mtime
            if self._last_mtime is not None and mtime == self._last_mtime:
                return

            # File changed: try reload. On parse error, keep last good set.
            try:
                with open(self._path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if not isinstance(data, list):
                    raise ValueError("denylist json must be a list")
                new_set = {str(s).upper() for s in data if str(s).strip()}
            except Exception as e:
                # Avoid spamming the same error for the same broken file version.
                if self._last_error_mtime != mtime:
                    print(f"⚠️ [Denylist] reload failed for {self._path}: {e}")
                    self._last_error_mtime = mtime
                return

            self._symbols = new_set
            self._last_mtime = mtime
            self._last_error_mtime = None

