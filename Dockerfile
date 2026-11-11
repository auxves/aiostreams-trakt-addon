FROM python:3.13-slim

RUN useradd --create-home --uid 10001 tracker \
    && mkdir -p /data \
    && chown tracker:tracker /data

WORKDIR /app
COPY aiostreams_trakt_addon /app/aiostreams_trakt_addon

USER tracker
ENV DATA_DIR=/data PORT=8787
VOLUME /data
EXPOSE 8787

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8787/healthz')" || exit 1

CMD ["python3", "-m", "aiostreams_trakt_addon"]
