"""
Configurações do proxy via variáveis de ambiente.
"""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    # Upstream
    upstream_base_url: str = Field("https://score.hsborges.dev")
    client_id: str = Field(...)

    # Rate limiting
    rate_limit_rps: float = Field(1.0)

    # Fila interna
    max_queue_size: int = Field(100)
    request_timeout_s: float = Field(30.0)

    # Cache
    cache_ttl_s: int = Field(60)
    cache_stale_ttl_s: int = Field(300)
    cache_max_size: int = Field(500)

    # Upstream HTTP
    upstream_timeout_s: float = Field(10.0)

    # Controle adaptativo de penalidade
    penalty_cooldown_s: float = Field(3.0)
    penalty_threshold_s: float = Field(2.5)

    # Retry
    max_retries: int = Field(2)


settings = Settings()
