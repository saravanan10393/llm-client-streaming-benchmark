# syntax=docker/dockerfile:1
ARG PYTHON_IMAGE=python:3.12-slim-trixie
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.13.9
ARG BUN_IMAGE=oven/bun:1.4.5-slim
ARG VALKEY_IMAGE=valkey/valkey:9.0.8-trixie
ARG NATS_IMAGE=nats:2.15.0-alpine

FROM ${UV_IMAGE} AS uv-bin
FROM ${VALKEY_IMAGE} AS valkey-bin
FROM ${NATS_IMAGE} AS nats-bin

FROM ${PYTHON_IMAGE} AS python-deps
COPY --from=uv-bin /uv /usr/local/bin/uv
WORKDIR /srv
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

FROM ${PYTHON_IMAGE} AS python
ENV PATH=/srv/.venv/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    UVICORN_HOST=0.0.0.0 UVICORN_PORT=8077
WORKDIR /srv
COPY --from=python-deps /srv/.venv /srv/.venv
COPY *.py ./
USER 65532:65532
EXPOSE 8077
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=5 \
    CMD python -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:'+os.getenv('UVICORN_PORT','8077')+'/healthz',timeout=2).close()"
CMD ["python","-m","uvicorn","server:app","--loop","uvloop","--http","httptools","--timeout-graceful-shutdown","25"]

FROM ${BUN_IMAGE} AS bun-deps
WORKDIR /srv/bunserver
COPY bunserver/package.json bunserver/bun.lock ./
RUN bun install --frozen-lockfile --production

FROM ${BUN_IMAGE} AS bun
ENV SSE_HOST=0.0.0.0 PORT=8077
WORKDIR /srv/bunserver
COPY --from=bun-deps /srv/bunserver/node_modules ./node_modules
COPY bunserver/ ./
USER bun
EXPOSE 8077
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=5 \
    CMD bun -e 'const r = await fetch("http://127.0.0.1:"+(Bun.env.PORT??"8077")+"/healthz",{signal:AbortSignal.timeout(2000)}); if (!r.ok) process.exit(1)'
CMD ["bun","run","server.ts"]

FROM python AS integration
USER root
# Valkey's Debian build links to systemd/OpenSSL; use the same Debian release.
RUN apt-get update && apt-get install -y --no-install-recommends libsystemd0 libssl3t64 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=bun-deps /usr/local/bin/bun /usr/local/bin/bun
COPY --from=bun-deps /srv/bunserver /srv/bunserver
COPY --from=valkey-bin /usr/local/bin/valkey-server /usr/local/bin/valkey-cli /usr/local/bin/
COPY --from=nats-bin /usr/local/bin/nats-server /usr/local/bin/nats-server
COPY bunserver/ ./bunserver/
COPY tests/ ./tests/
COPY tools/ ./tools/
USER 65532:65532
HEALTHCHECK NONE
CMD ["python","-m","unittest","discover","-s","tests","-v"]

# Prefer the slimmer Bun service image when no target is specified.
FROM bun AS default
