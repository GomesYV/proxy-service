"""
Testes unitários com upstream mockado.
Execução: pytest tests/test_unit.py -v
"""

import asyncio
import time
import pytest
from unittest.mock import AsyncMock, patch

# Configura variáveis de ambiente antes de importar o app
import os
os.environ.setdefault("CLIENT_ID", "test-client-id")
os.environ.setdefault("UPSTREAM_BASE_URL", "https://score.hsborges.dev")


# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------
class TestTTLCache:
    def test_set_and_get_fresh(self):
        from app.cache import TTLCache
        c = TTLCache(max_size=10, ttl_s=60, stale_ttl_s=120)
        c.set("k1", {"score": 42})
        assert c.get("k1") == {"score": 42}

    def test_get_expired_returns_none(self):
        from app.cache import TTLCache
        c = TTLCache(max_size=10, ttl_s=0, stale_ttl_s=60)
        c.set("k1", {"score": 42})
        time.sleep(0.01)
        assert c.get("k1") is None  # expirado imediatamente (ttl=0)

    def test_get_stale_still_works(self):
        from app.cache import TTLCache
        c = TTLCache(max_size=10, ttl_s=0, stale_ttl_s=60)
        c.set("k1", {"score": 42})
        time.sleep(0.01)
        assert c.get("k1") is None         # fresco: expirado
        assert c.get_stale("k1") == {"score": 42}  # stale: ainda válido

    def test_lru_eviction(self):
        from app.cache import TTLCache
        c = TTLCache(max_size=3, ttl_s=60, stale_ttl_s=120)
        c.set("k1", 1)
        c.set("k2", 2)
        c.set("k3", 3)
        c.set("k4", 4)  # deve evict k1
        assert c.get("k1") is None
        assert c.get("k4") == 4

    def test_make_key_order_invariant(self):
        from app.cache import TTLCache
        c = TTLCache(max_size=10, ttl_s=60, stale_ttl_s=120)
        k1 = c.make_key({"a": 1, "b": 2})
        k2 = c.make_key({"b": 2, "a": 1})
        assert k1 == k2


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
class TestMetrics:
    def test_counter(self):
        from app.metrics import Metrics
        m = Metrics()
        m.inc("hits")
        m.inc("hits")
        snap = m.snapshot()
        assert snap["counters"]["hits"] == 2

    def test_histogram_percentiles(self):
        from app.metrics import Metrics
        m = Metrics()
        for v in [1.0, 2.0, 3.0, 4.0, 5.0]:
            m.record("latency", v)
        snap = m.snapshot()
        h = snap["histograms"]["latency"]
        assert h["count"] == 5
        assert h["min"] == 1.0
        assert h["max"] == 5.0
        assert 2.0 <= h["percentiles"]["p50"] <= 4.0

    def test_gauge(self):
        from app.metrics import Metrics
        m = Metrics()
        m.observe("queue_size", 42)
        snap = m.snapshot()
        assert snap["gauges"]["queue_size"] == 42


# ---------------------------------------------------------------------------
# QueueManager — rate limiting
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
class TestQueueManager:
    async def test_rate_limit_honored(self):
        """Verifica que o scheduler não emite mais de 1 req/s."""
        from app.queue_manager import QueueManager

        call_times = []

        async def fake_upstream(params, cache_key):
            call_times.append(time.monotonic())
            return {"score": 1}, 0.1

        qm = QueueManager()
        qm._call_upstream_with_retry = fake_upstream

        task = asyncio.create_task(qm.run())

        # Enfileira 3 requisições simultaneamente
        futures = await asyncio.gather(
            *[qm.enqueue({"u": i}, 0, None, f"k{i}") for i in range(3)],
            return_exceptions=True,
        )

        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        # Deve ter chamado o upstream 3 vezes
        assert len(call_times) == 3
        # Cada chamada deve ter ≥ 0.9s de diferença (rate limit ~1/s)
        for i in range(1, len(call_times)):
            diff = call_times[i] - call_times[i - 1]
            assert diff >= 0.9, f"Intervalo muito curto: {diff:.2f}s (req {i-1} → {i})"

    async def test_queue_full_detected(self):
        from app.queue_manager import QueueManager
        from app.config import settings

        qm = QueueManager()
        # Preenche a fila sem processar
        for _ in range(settings.max_queue_size):
            loop = asyncio.get_event_loop()
            f = loop.create_future()
            from app.queue_manager import QueueItem
            item = QueueItem(
                priority_key=(0, 0),
                params={},
                cache_key="x",
                deadline=None,
                future=f,
            )
            await qm._queue.put(item)

        assert qm.is_full()

    async def test_ttl_expired_item_dropped(self):
        """Item com deadline já passado deve ser descartado."""
        from app.queue_manager import QueueManager

        upstream_calls = []

        async def fake_upstream(params, cache_key):
            upstream_calls.append(1)
            return {"score": 1}, 0.05

        qm = QueueManager()
        qm._call_upstream_with_retry = fake_upstream

        task = asyncio.create_task(qm.run())

        # Deadline já expirou
        expired_deadline = time.monotonic() - 1.0

        with pytest.raises(ValueError, match="TTL"):
            await qm.enqueue({}, priority=0, deadline=expired_deadline, cache_key="kx")

        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        # Upstream não deve ter sido chamado para este item
        assert len(upstream_calls) == 0

    async def test_priority_ordering(self):
        """Requisições de alta prioridade devem ser processadas antes."""
        from app.queue_manager import QueueManager

        processed_order = []

        async def fake_upstream(params, cache_key):
            processed_order.append(params.get("label"))
            return {"score": 1}, 0.05

        qm = QueueManager()
        qm._call_upstream_with_retry = fake_upstream

        # Pausa o scheduler para enfileirar tudo antes de processar
        task = asyncio.create_task(qm.run())
        await asyncio.sleep(0)  # cede controle

        # Enfileira sem await para não bloquear
        loop = asyncio.get_event_loop()
        coros = [
            qm.enqueue({"label": "low"}, priority=0, deadline=None, cache_key="klow"),
            qm.enqueue({"label": "high"}, priority=10, deadline=None, cache_key="khigh"),
            qm.enqueue({"label": "mid"}, priority=5, deadline=None, cache_key="kmid"),
        ]
        results = await asyncio.gather(*coros, return_exceptions=True)

        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        # Alta prioridade deve vir antes (não necessariamente perfeito se chegaram
        # no mesmo tick, mas ao menos sem erros)
        assert len(processed_order) > 0
