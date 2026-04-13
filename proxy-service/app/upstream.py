"""
Cliente HTTP para o upstream score.hsborges.dev.
Injeta o Client ID e trata timeouts/erros.
"""

import time
import httpx

from app.config import settings
from app.metrics import metrics


class UpstreamClient:
    """
    Wrapper sobre httpx.AsyncClient.
    Injeta CLIENT_ID em todas as requisições.
    Detecta penalidade por latência elevada.
    """

    def __init__(self):
        self._client: httpx.AsyncClient | None = None

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                base_url=settings.upstream_base_url,
                timeout=settings.upstream_timeout_s,
            )
        return self._client

    async def get_score(self, params: dict) -> tuple[dict, float]:
        """
        Chama GET /score no upstream.
        Retorna (resultado_json, latencia_s).
        """
        # Injeta client_id
        upstream_params = {**params, "client_id": settings.client_id}

        t0 = time.monotonic()
        try:
            resp = await self.client.get("/score", params=upstream_params)
            latency = time.monotonic() - t0

            metrics.record("upstream_latency_s", latency)
            metrics.inc("upstream_requests")

            if resp.status_code == 200:
                metrics.inc("upstream_success")
                return resp.json(), latency
            else:
                metrics.inc("upstream_errors")
                return {
                    "error": "UPSTREAM_ERROR",
                    "status_code": resp.status_code,
                    "detail": resp.text[:500],
                }, latency

        except httpx.TimeoutException as e:
            latency = time.monotonic() - t0
            metrics.inc("upstream_timeouts")
            metrics.record("upstream_latency_s", latency)
            return {"error": "UPSTREAM_TIMEOUT", "detail": str(e)}, latency

        except httpx.RequestError as e:
            latency = time.monotonic() - t0
            metrics.inc("upstream_errors")
            return {"error": "UPSTREAM_CONNECTION_ERROR", "detail": str(e)}, latency

    async def close(self):
        if self._client and not self._client.is_closed:
            await self._client.aclose()


upstream_client = UpstreamClient()
