FROM ghcr.io/astral-sh/uv:bookworm AS builder
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy

ENV UV_NO_DEV=1
ENV UV_PYTHON_INSTALL_DIR=/python
ENV UV_PYTHON_PREFERENCE=only-managed

WORKDIR /app

COPY .python-version ./

RUN uv python install

COPY pyproject.toml uv.lock ./

RUN uv sync --no-dev --locked --no-install-project
COPY . /app
RUN uv sync --no-dev --locked

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /python /python
COPY --from=builder /app /app

ENV PATH="/app/.venv/bin:$PATH"
ENV DATA_DIR=/data

WORKDIR /app

ARG APP_UID=10001
ARG APP_GID=10001

RUN groupadd --gid ${APP_GID} addon \
    && useradd --uid ${APP_UID} --gid addon --home-dir /app --shell /usr/sbin/nologin addon \
    && mkdir -p ${DATA_DIR} \
    && chown -R addon:addon /app ${DATA_DIR}

USER addon

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD python -c "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ.get('PORT', '8787') + '/healthz', timeout=4)"

ENTRYPOINT [ "aiostreams-trakt-addon" ]
