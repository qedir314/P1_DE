FROM python:3.12-slim-bookworm AS builder

WORKDIR /build
COPY pyproject.toml ./
COPY src/ ./src/
RUN python -m venv --without-pip /opt/venv \
    && python -m pip --python /opt/venv install --no-cache-dir .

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
