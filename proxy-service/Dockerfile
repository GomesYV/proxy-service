FROM python:3.12-slim

WORKDIR /app

# Instala dependências
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copia código
COPY app/ ./app/

# Porta padrão
EXPOSE 8000

# Variáveis de ambiente com defaults (CLIENT_ID é obrigatório)
ENV UPSTREAM_BASE_URL=https://score.hsborges.dev
ENV RATE_LIMIT_RPS=1.0
ENV MAX_QUEUE_SIZE=100
ENV REQUEST_TIMEOUT_S=30.0
ENV CACHE_TTL_S=60
ENV CACHE_STALE_TTL_S=300
ENV CACHE_MAX_SIZE=500
ENV UPSTREAM_TIMEOUT_S=10.0
ENV PENALTY_THRESHOLD_S=2.5
ENV PENALTY_COOLDOWN_S=3.0
ENV MAX_RETRIES=2

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "info"]
