"""
Métricas internas do proxy.
Padrão: contadores + histograma de latência.
"""

import time
import threading
from collections import defaultdict
from typing import Dict, List


class Metrics:
    """
    Métricas leves sem dependência externa.
    Thread-safe com Lock simples (compatível com asyncio via GIL para operações atômicas).
    """

    PERCENTILES = [0.50, 0.90, 0.95, 0.99]

    def __init__(self):
        self._lock = threading.Lock()
        self._counters: Dict[str, int] = defaultdict(int)
        self._gauges: Dict[str, float] = defaultdict(float)
        self._histograms: Dict[str, List[float]] = defaultdict(list)
        self._start = time.time()

    # --- Contadores ---
    def inc(self, name: str, value: int = 1) -> None:
        with self._lock:
            self._counters[name] += value

    # --- Gauges (valor instantâneo) ---
    def observe(self, name: str, value: float) -> None:
        with self._lock:
            self._gauges[name] = value

    # --- Histogramas (latência, tamanho de fila) ---
    def record(self, name: str, value: float) -> None:
        with self._lock:
            h = self._histograms[name]
            h.append(value)
            # Mantém apenas os últimos 10k pontos para evitar memory leak
            if len(h) > 10_000:
                self._histograms[name] = h[-5_000:]

    # --- Snapshot para exposição ---
    def snapshot(self) -> dict:
        with self._lock:
            counters = dict(self._counters)
            gauges = dict(self._gauges)
            histograms = {}
            for name, values in self._histograms.items():
                if not values:
                    continue
                sorted_v = sorted(values)
                n = len(sorted_v)
                histograms[name] = {
                    "count": n,
                    "min": sorted_v[0],
                    "max": sorted_v[-1],
                    "mean": sum(sorted_v) / n,
                    "percentiles": {
                        f"p{int(p*100)}": sorted_v[min(int(p * n), n - 1)]
                        for p in self.PERCENTILES
                    },
                }

        return {
            "uptime_s": round(time.time() - self._start, 1),
            "counters": counters,
            "gauges": gauges,
            "histograms": histograms,
        }


metrics = Metrics()
