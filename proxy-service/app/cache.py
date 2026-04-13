"""
Cache TTL com suporte a stale (dados expirados para fallback).
Thread-safe via asyncio (single-threaded event loop).
"""

import time
import json
import hashlib
from collections import OrderedDict
from typing import Any, Optional

from app.config import settings


class TTLCache:
    """
    LRU Cache com TTL duplo:
    - ttl_s: dados "frescos" (retornados normalmente)
    - stale_ttl_s: dados "velhos" (retornados em degradação)
    """

    def __init__(self, max_size: int, ttl_s: int, stale_ttl_s: int):
        self._store: OrderedDict[str, dict] = OrderedDict()
        self.max_size = max_size
        self.ttl_s = ttl_s
        self.stale_ttl_s = stale_ttl_s

    def make_key(self, params: dict) -> str:
        """Gera chave de cache a partir dos query params (ordem não importa)."""
        canonical = json.dumps(params, sort_keys=True)
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    def set(self, key: str, value: Any) -> None:
        now = time.monotonic()
        entry = {
            "value": value,
            "fresh_until": now + self.ttl_s,
            "stale_until": now + self.stale_ttl_s,
        }
        if key in self._store:
            self._store.move_to_end(key)
        self._store[key] = entry
        # Evict LRU se necessário
        while len(self._store) > self.max_size:
            self._store.popitem(last=False)

    def get(self, key: str) -> Optional[Any]:
        """Retorna valor se ainda 'fresco', ou None."""
        entry = self._store.get(key)
        if entry is None:
            return None
        if time.monotonic() <= entry["fresh_until"]:
            self._store.move_to_end(key)
            return entry["value"]
        return None

    def get_stale(self, key: str) -> Optional[Any]:
        """Retorna valor mesmo expirado (para fallback), ou None se muito antigo."""
        entry = self._store.get(key)
        if entry is None:
            return None
        if time.monotonic() <= entry["stale_until"]:
            return entry["value"]
        # Remove entrada muito velha
        del self._store[key]
        return None

    def size(self) -> int:
        return len(self._store)


cache = TTLCache(
    max_size=settings.cache_max_size,
    ttl_s=settings.cache_ttl_s,
    stale_ttl_s=settings.cache_stale_ttl_s,
)
