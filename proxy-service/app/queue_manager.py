"""
Núcleo do proxy: fila de prioridade + scheduler (1 req/s) + controle adaptativo.

Padrões utilizados:
- Proxy Pattern: abstrai o acesso ao upstream
- Queue/Buffer: asyncio.PriorityQueue para backpressure
- Strategy: política de fila configurável (prioridade + TTL/deadline)
- Circuit Breaker light: bloqueia chamadas upstream durante degradação
"""

import asyncio
import time
import logging
from dataclasses import dataclass, field
from typing import Any, Optional

from app.config import settings
from app.metrics import metrics
from app.upstream import upstream_client
from app.cache import cache

logger = logging.getLogger(__name__)


@dataclass(order=True)
class QueueItem:
    """
    Item da fila de prioridade.
    Prioridade invertida: menor valor → maior prioridade no heap.
    Tie-break por arrival_order para garantir FIFO entre mesma prioridade.
    """
    priority_key: tuple = field(compare=True)      # (negativo_da_prioridade, arrival_order)
    params: dict = field(compare=False)
    cache_key: str = field(compare=False)
    deadline: Optional[float] = field(compare=False)  # monotonic deadline, None = sem TTL
    future: asyncio.Future = field(compare=False)


class QueueManager:
    """
    Gerencia a fila interna e o scheduler que emite ao upstream.

    Responsabilidades:
    1. Enfileirar requisições com prioridade e deadline.
    2. Processar 1 req/s ao upstream (rate limit externo).
    3. Detectar penalidade (resposta lenta) e reduzir cadência adaptativamente.
    4. Fazer retry em falhas transitórias.
    5. Popular o cache com resultados bem-sucedidos.
    """

    def __init__(self):
        self._queue: asyncio.PriorityQueue = asyncio.PriorityQueue(
            maxsize=settings.max_queue_size
        )
        self._arrival_counter: int = 0
        self._penalty_active: bool = False
        self._upstream_healthy: bool = True
        self._consecutive_errors: int = 0
        self._interval: float = 1.0 / settings.rate_limit_rps  # segundos entre req upstream
        self._last_request_time: float = 0.0

    @property
    def penalty_active(self) -> bool:
        return self._penalty_active

    @property
    def upstream_healthy(self) -> bool:
        return self._upstream_healthy

    def is_full(self) -> bool:
        return self._queue.full()

    def queue_size(self) -> int:
        return self._queue.qsize()

    async def enqueue(
        self,
        params: dict,
        priority: int,
        deadline: Optional[float],
        cache_key: str,
    ) -> Any:
        """
        Coloca a requisição na fila e aguarda o resultado.
        Lança asyncio.TimeoutError se o timeout total for atingido.
        Lança ValueError se o TTL da fila vencer.
        """
        loop = asyncio.get_event_loop()
        future: asyncio.Future = loop.create_future()
        self._arrival_counter += 1

        item = QueueItem(
            priority_key=(-priority, self._arrival_counter),
            params=params,
            cache_key=cache_key,
            deadline=deadline,
            future=future,
        )

        await self._queue.put(item)
        metrics.observe("queue_size", self.queue_size())

        # Aguarda resultado com timeout global
        try:
            return await asyncio.wait_for(future, timeout=settings.request_timeout_s)
        except asyncio.TimeoutError:
            future.cancel()
            raise

    async def run(self):
        """
        Loop principal do scheduler.
        Consome a fila e emite 1 req/s ao upstream.
        """
        logger.info("QueueManager scheduler iniciado.")
        while True:
            try:
                item: QueueItem = await self._queue.get()
                metrics.observe("queue_size", self.queue_size())

                # TTL vencido? Descarta.
                if item.deadline is not None and time.monotonic() > item.deadline:
                    if not item.future.done():
                        item.future.set_exception(ValueError("TTL da requisição expirou na fila (DROPPED)."))
                    metrics.inc("requests_dropped_ttl")
                    logger.warning("Requisição descartada por TTL expirado.")
                    self._queue.task_done()
                    continue

                # Future cancelada (cliente desistiu)?
                if item.future.done():
                    self._queue.task_done()
                    continue

                # Rate limiting: garante intervalo mínimo entre chamadas upstream
                await self._wait_for_slot()

                # Executa chamada upstream (com retry)
                result = await self._call_upstream_with_retry(item.params, item.cache_key)

                # Resolve future do chamador
                if not item.future.done():
                    item.future.set_result(result)

                self._queue.task_done()

            except asyncio.CancelledError:
                logger.info("QueueManager scheduler encerrado.")
                break
            except Exception as e:
                logger.exception(f"Erro inesperado no scheduler: {e}")
                self._queue.task_done()

    async def _wait_for_slot(self):
        """
        Garante que não sejam feitas mais de 1 req/s ao upstream.
        Inclui backoff extra quando penalidade foi detectada.
        """
        now = time.monotonic()
        elapsed = now - self._last_request_time
        wait = self._interval - elapsed

        # Se penalidade ativa, adiciona cooldown extra
        if self._penalty_active:
            wait += settings.penalty_cooldown_s
            logger.warning(f"Penalidade ativa — aguardando cooldown extra de {settings.penalty_cooldown_s}s.")
            metrics.inc("penalty_cooldowns")
            self._penalty_active = False  # reset após cooldown

        if wait > 0:
            await asyncio.sleep(wait)

        self._last_request_time = time.monotonic()

    async def _call_upstream_with_retry(self, params: dict, cache_key: str) -> dict:
        """
        Chama o upstream com retry em falhas transitórias.
        Detecta penalidade por latência e ajusta cadência.
        """
        for attempt in range(settings.max_retries + 1):
            result, latency = await upstream_client.get_score(params)

            metrics.record("e2e_latency_s", latency)

            if result.get("error") in ("UPSTREAM_TIMEOUT", "UPSTREAM_CONNECTION_ERROR"):
                self._consecutive_errors += 1
                self._upstream_healthy = self._consecutive_errors < 3
                metrics.inc("upstream_retries")
                logger.warning(f"Falha upstream (tentativa {attempt+1}): {result['error']}")
                if attempt < settings.max_retries:
                    await asyncio.sleep(0.5 * (attempt + 1))
                continue

            # Detecta penalidade: resposta mais lenta que o esperado
            if latency > settings.penalty_threshold_s:
                logger.warning(
                    f"Penalidade detectada! Latência={latency:.2f}s > threshold={settings.penalty_threshold_s}s"
                )
                metrics.inc("penalties_detected")
                self._penalty_active = True

            # Sucesso
            self._consecutive_errors = 0
            self._upstream_healthy = True

            if not result.get("error"):
                cache.set(cache_key, result)

            return result

        # Esgotou retries
        metrics.inc("upstream_retries_exhausted")
        self._upstream_healthy = False
        return result  # retorna o último erro


queue_manager = QueueManager()
