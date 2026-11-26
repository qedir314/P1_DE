FROM python:3.12-slim-bookworm AS builder

WORKDIR /build
COPY pyproject.toml ./
COPY src/ ./src/
RUN python -m venv --without-pip /opt/venv \
    && python -m pip --python /opt/venv install --no-cache-dir .

FROM --platform=$BUILDPLATFORM python:3.12-slim-bookworm AS supercronic
ARG TARGETARCH
# Digests from the Supercronic v0.2.51 release assets.
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) checksum=cc232108374e8e2b537045f2d5eaa1229f619db314c3ba6a14d38b35dc0aa123 ;; \
      arm64) checksum=4ae22576a78223d8ccdf5f3b3660a5cbb5288416bf0ca96afc4a36d195932b94 ;; \
      arm) checksum=cf8722c97a14d07f1dfa405ea8ce436de828cd4bf51f607c6d254d252400f355 ;; \
      386) checksum=2f22af4b2f83e8b616bce06fef2da246157ab5ac3e85d3b52f6885abdc18dca3 ;; \
      *) echo "Supercronic has no Linux release for $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    python -c 'import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], "/supercronic")' \
      "https://github.com/aptible/supercronic/releases/download/v0.2.51/supercronic-linux-$TARGETARCH"; \
    echo "$checksum  /supercronic" | sha256sum --check; \
    chmod 755 /supercronic

FROM python:3.12-slim-bookworm AS runtime

ARG GIT_SHA=""
LABEL org.opencontainers.image.revision="$GIT_SHA"
ENV GIT_SHA="$GIT_SHA" \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd --system --gid 10001 quake \
    && useradd --system --uid 10001 --gid quake --home-dir /app --no-create-home quake

WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
COPY migrations/*.sql ./migrations/

USER quake:quake
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD ["python", "-c", "import httpx, psycopg, pydantic, quake_pipeline"]
CMD ["python", "-m", "quake_pipeline"]

FROM runtime AS scheduler
USER root
COPY --from=supercronic /supercronic /usr/local/bin/supercronic
RUN install -d -m 0700 -o quake -g quake /var/lib/quake-scheduler
ENV TZ=UTC
USER quake:quake
CMD ["python", "-m", "quake_pipeline.scheduler"]

FROM runtime AS pipeline
