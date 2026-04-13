"""
Proxy Service — Lidando com Rate Limiting
Ponto de entrada da aplicação FastAPI.
"""

import asyncio
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, HTTPException, Header
from fastapi.responses import JSONResponse

from app.config import settings
from app.metrics import metrics
from app.queue_manager import queue_manager
from app.cache import cache


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Inicia e encerra o scheduler de fila em background."""
    task = asyncio.create_task(queue_manager.run())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(
    title="Proxy Service",
    description="Proxy resiliente com rate limiting, fila, cache e métricas.",
    version="1.0.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# RF1 — GET /proxy/score
# ---------------------------------------------------------------------------
@app.get("/proxy/score")
async def proxy_score(
    request: Request,
    x_priority: int = Header(default=0, alias="X-Priority"),
    x_ttl: int = Header(default=0, alias="X-TTL"),
):
    """
    Repassa chamadas ao upstream score.hsborges.dev/score.
    - Injeta o Client ID automaticamente.
    - Gerencia fila, rate limit e cache.
    - Aceita header X-Priority (int, maior = mais prioritário).
    - Aceita header X-TTL (segundos, 0 = sem TTL próprio).
    """
    params = dict(request.query_params)

    # Cache hit?
    cache_key = cache.make_key(params)
    cached = cache.get(cache_key)
    if cached is not None:
        metrics.inc("cache_hits")
        return JSONResponse(content=cached, headers={"X-Cache": "HIT"})

    metrics.inc("cache_misses")

    # Fila cheia → política de degradação
    if queue_manager.is_full():
        metrics.inc("requests_shed")
        # Tenta retornar stale cache se disponível
        stale = cache.get_stale(cache_key)
        if stale is not None:
            metrics.inc("stale_cache_served")
            return JSONResponse(
                content=stale,
                status_code=200,
                headers={"X-Cache": "STALE", "X-Degraded": "queue-full"},
            )
        raise HTTPException(
            status_code=503,
            detail={
                "error": "SHED_LOAD",
                "reason": "Fila interna cheia. Tente novamente em instantes.",
                "queue_size": queue_manager.queue_size(),
            },
        )

    # Enfileira a requisição
    deadline = time.monotonic() + x_ttl if x_ttl > 0 else None
    metrics.inc("requests_enqueued")
    metrics.observe("queue_size", queue_manager.queue_size())

    try:
        result = await queue_manager.enqueue(
            params=params,
            priority=x_priority,
            deadline=deadline,
            cache_key=cache_key,
        )
    except asyncio.TimeoutError:
        metrics.inc("requests_timeout")
        raise HTTPException(status_code=504, detail={"error": "TIMEOUT", "reason": "Tempo de espera na fila esgotado."})
    except ValueError as e:
        # TTL vencido na fila
        metrics.inc("requests_dropped_ttl")
        raise HTTPException(status_code=410, detail={"error": "DROPPED", "reason": str(e)})

    if result.get("error"):
        metrics.inc("upstream_errors")
        raise HTTPException(status_code=502, detail=result)

    return JSONResponse(content=result, headers={"X-Cache": "MISS"})


# ---------------------------------------------------------------------------
# RF2 — GET /metrics
# ---------------------------------------------------------------------------
@app.get("/metrics")
async def get_metrics():
    """Expõe métricas de uso do proxy."""
    return JSONResponse(content=metrics.snapshot())


# ---------------------------------------------------------------------------
# RF3 — GET /health
# ---------------------------------------------------------------------------
@app.get("/health")
async def health():
    """Liveness/Readiness check."""
    return {
        "status": "ok",
        "queue_size": queue_manager.queue_size(),
        "upstream_healthy": queue_manager.upstream_healthy,
        "penalty_active": queue_manager.penalty_active,
    }
