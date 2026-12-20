# syntax=docker/dockerfile:1

FROM python:3.11-slim-bookworm AS wheel-builder

ARG INSTALL_STT=0
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src

RUN if [ "$INSTALL_STT" = "1" ]; then \
      python -m pip wheel --wheel-dir /wheels ".[stt]"; \
    else \
      python -m pip wheel --wheel-dir /wheels .; \
    fi

FROM python:3.11-slim-bookworm

ARG INSTALL_STT=0
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    BRIDGE_STATE_DIR=/data \
    MUSE_CREDENTIALS_DIR=/data/muse \
    PUSH_HOST=127.0.0.1 \
    PUSH_PORT=8765

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates ffmpeg libgomp1 openssh-client \
    && rm -rf /var/lib/apt/lists/*

COPY --from=wheel-builder /wheels /wheels
RUN python -m pip install --no-index --no-deps /wheels/*.whl \
    && rm -rf /wheels

RUN useradd --create-home --uid 10001 bridge \
    && mkdir -p /data \
    && chown bridge:bridge /data \
    && chmod 700 /data

USER bridge
VOLUME ["/data"]
EXPOSE 8765

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD ["python", "-m", "wechat_muse_bridge", "healthcheck", "--max-age", "90"]

ENTRYPOINT ["python", "-m", "wechat_muse_bridge"]
CMD ["run"]

